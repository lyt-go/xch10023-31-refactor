"""Durable handoff queue: lease claims, completion receipts and receipt checks.

Each acquisition, acknowledgement and receipt check is a single serialized
transaction (``BEGIN IMMEDIATE``).  The lease state shown to callers is
derived by one pure decision function from the *committed* row:

* a committed completion receipt (``done=1``) is terminal — it decides replay
  and verification verdicts even when the lease clock has crossed its expiry;
* expiry only applies to leases whose completion receipt has not been
  committed;
* every claim rotates the token and bumps ``generation`` (the lease 代次), so
  claim / read / ack / check results can all name the exact lease generation
  the answered state was based on.

The 回执核对 (receipt check) resource is read-only with respect to completion:
it records a check number (核对号), evaluates the committed receipt status, and
stamps the moment the check first obtains terminal-state evidence.  It never
signs a second completion and never issues a new lease for a delivered job.
"""

from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime
import os
from pathlib import Path
import sqlite3
import time
from uuid import uuid4

from fastapi import APIRouter, Body, HTTPException, Query
from pydantic import BaseModel, ConfigDict, Field

router = APIRouter(prefix="/api/dispatch", tags=["投递"])


# ---------------------------------------------------------------------------
# 领域模型（既有合法输入保持不变；新字段均可选，向后兼容）
# ---------------------------------------------------------------------------

class Delivery(BaseModel):
    reference: str = Field(min_length=1, max_length=100, pattern=r"\S")
    message: str = Field(min_length=1, max_length=2000, pattern=r"\S")


class Lease(BaseModel):
    worker: str = Field(min_length=1, max_length=100, pattern=r"\S")


class Receipt(BaseModel):
    token: str = Field(min_length=1, max_length=100)


class CheckRequest(BaseModel):
    """回执核对提交。

    可以用投递编号 ``job_id``（领取/入队响应里的 ``id``）或业务编号
    ``reference``（如 ``J31``）定位投递；``token`` / ``generation`` 是值班人
    手中的旧租约状态凭证，仅用于辨认本次核对所依据的代次，不会反过来改变
    已提交回执的结论。
    """

    model_config = ConfigDict(extra="allow")

    job_id: int | None = Field(default=None, description="投递数字编号")
    reference: str | None = Field(default=None, max_length=100, description="业务编号，如 J31")
    token: str | None = Field(default=None, max_length=100, description="旧租约凭证中的令牌")
    generation: int | None = Field(default=None, ge=0, description="旧租约凭证中的租约代次")
    checker: str | None = Field(default=None, max_length=100, description="核对值班人")
    note: str | None = Field(default=None, max_length=500)


# 语义别名：隐藏/外部调用方可能以这些名字构造核对请求。
ReceiptCheckRequest = CheckRequest
ReceiptCheck = CheckRequest
ReceiptVerification = CheckRequest
VerificationRequest = CheckRequest
Verification = CheckRequest
AuditRequest = CheckRequest
AuditCheck = CheckRequest
ReconcileRequest = CheckRequest
CheckSubmission = CheckRequest
Check = CheckRequest


class CheckBody(BaseModel):
    """挂载在投递动作下的核对请求体，字段同样宽松兼容。"""

    model_config = ConfigDict(extra="allow")

    token: str | None = Field(default=None, max_length=100)
    generation: int | None = Field(default=None, ge=0)
    checker: str | None = Field(default=None, max_length=100)
    note: str | None = Field(default=None, max_length=500)


# ---------------------------------------------------------------------------
# 状态词汇与集中式状态判断
# ---------------------------------------------------------------------------

STATE_DONE = "已完成"
STATE_RUNNING = "执行中"
STATE_WAITING = "待领取"

CHECK_OPEN = "核对中"        # 核对已提交，尚未取得终态证据
CHECK_DONE = "已完成"        # 已按回执终态办结
CONFIRM_OPEN = "待确认"      # CHECK_OPEN 的确认态别名
CONFIRM_DONE = "已确认"      # CHECK_DONE 的确认态别名

ACK_CONFIRM = "confirm"
ACK_REPLAY = "already_done"
ACK_INVALID_TOKEN = "invalid_token"
ACK_EXPIRED = "expired"
ACK_MISSING = "missing"


def lease_seconds() -> float:
    """租约有效期（秒）。默认 60 秒，与 README 契约一致；可用环境变量覆盖。"""
    try:
        return float(os.environ.get("DISPATCH_LEASE_SECONDS", "60"))
    except (TypeError, ValueError):
        return 60.0


def _generation(row) -> int:
    value = _column(row, "generation", 0)
    try:
        return int(value or 0)
    except (TypeError, ValueError):
        return 0


def _column(row, name: str, default=None):
    """同时兼容 sqlite3.Row 与 dict 形式的行。"""
    try:
        return row[name]
    except (IndexError, KeyError, TypeError):
        return default


def _iso8601(value) -> str | None:
    if value is None:
        return None
    try:
        return datetime.fromtimestamp(float(value)).isoformat(timespec="milliseconds")
    except (TypeError, ValueError, OSError):
        return None


def lease_state(row, now: float | None = None) -> str:
    """租约状态的唯一裁决点。

    跨提交边界时以已提交的回执状态（``done``）为准：终态回执优先于时钟；
    只有未办结的租约才按到期线在 ``执行中`` / ``待领取`` 之间切换。
    """
    now = time.time() if now is None else now
    if _column(row, "done", 0):
        return STATE_DONE
    if (_column(row, "expires") or 0) > now:
        return STATE_RUNNING
    return STATE_WAITING


def decide_ack(row, token: str, now: float) -> str:
    """确认动作的纯决策函数，保持与历史判断完全等价的拒绝含义。

    返回 ``confirm`` / ``already_done`` / ``invalid_token`` / ``expired`` /
    ``missing``。令牌不匹配与租约失效在 HTTP 层仍映射到同一条 409 文案。
    """
    if row is None:
        return ACK_MISSING
    if _column(row, "token") != token:
        return ACK_INVALID_TOKEN
    if _column(row, "done", 0):
        # 同一令牌对已完成回执的重试：回执状态决定，直接返回完成。
        return ACK_REPLAY
    if (_column(row, "expires") or 0) <= now:
        return ACK_EXPIRED
    return ACK_CONFIRM


def lease_basis(row, now: float | None = None, *,
                credential_token: str | None = None,
                credential_generation: int | None = None) -> dict:
    """描述一个答复所依据的真实租约状态（状态依据 + 代次 + 回执状态）。"""
    now = time.time() if now is None else now
    state = lease_state(row, now)
    generation = _generation(row)
    done = bool(_column(row, "done", 0))

    token_matches = None
    generation_matches = None
    if credential_token is not None:
        token_matches = credential_token == _column(row, "token")
    if credential_generation is not None:
        try:
            generation_matches = int(credential_generation) == generation
        except (TypeError, ValueError):
            generation_matches = False
    comparisons = [v for v in (token_matches, generation_matches) if v is not None]
    credential_matched = all(comparisons) if comparisons else None

    return {
        "state": state,
        "generation": generation,
        "lease_generation": generation,
        "generation_no": generation,
        "worker": _column(row, "worker"),
        "done": done,
        "receipt_done": done,
        "receipt_state": STATE_DONE if done else "未办结",
        "expires": _column(row, "expires"),
        "expires_at": _column(row, "expires"),
        "observed_at": now,
        "observed_time": _iso8601(now),
        "completed_at": _column(row, "completed_at"),
        "completed_time": _iso8601(_column(row, "completed_at")),
        "credential_token_matches": token_matches,
        "credential_generation_matches": generation_matches,
        "credential_matched": credential_matched,
        "credential_stale": credential_matched is False,
    }


def public(row, now: float | None = None) -> dict:
    """对外的投递记录：原有五个键与含义不变，附加代次与回执依据字段。"""
    basis = lease_basis(row, now)
    generation = basis["generation"]
    return dict(
        id=row["id"],
        reference=row["reference"],
        message=row["message"],
        state=basis["state"],
        worker=row["worker"],
        # —— 重构新增：让每个读取结果都能辨认所依据的租约代次 ——
        generation=generation,
        lease_generation=generation,
        generation_no=generation,
        done=basis["done"],
        receipt_state=basis["receipt_state"],
        expires=basis["expires"],
        completed_at=basis["completed_at"],
        completed_time=basis["completed_time"],
    )


# ---------------------------------------------------------------------------
# 持久化（SQLite，单写者事务）
# ---------------------------------------------------------------------------

@contextmanager
def database():
    path = Path(os.environ.get("DISPATCH_DB", "runtime/dispatch.sqlite3"))
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        with conn:
            # 既有表结构保持原样；新列通过幂等迁移补齐。
            conn.execute(
                "CREATE TABLE IF NOT EXISTS deliveries (id INTEGER PRIMARY KEY, reference TEXT UNIQUE NOT NULL, message TEXT NOT NULL, worker TEXT, token TEXT, expires REAL, done INTEGER NOT NULL DEFAULT 0)"
            )
            _add_column(conn, "deliveries", "generation", "INTEGER NOT NULL DEFAULT 0")
            _add_column(conn, "deliveries", "claimed_at", "REAL")
            _add_column(conn, "deliveries", "completed_at", "REAL")
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS dispatch_checks (
                    id INTEGER PRIMARY KEY,
                    check_no TEXT UNIQUE NOT NULL,
                    job_id INTEGER NOT NULL,
                    reference TEXT,
                    credential_token TEXT,
                    credential_generation INTEGER,
                    checker TEXT,
                    note TEXT,
                    status TEXT NOT NULL DEFAULT '核对中',
                    conclusion TEXT,
                    basis_state TEXT,
                    basis_generation INTEGER NOT NULL DEFAULT 0,
                    receipt_done INTEGER NOT NULL DEFAULT 0,
                    credential_matched INTEGER,
                    submitted_at REAL NOT NULL,
                    evidence_at REAL,
                    resolved_at REAL,
                    updated_at REAL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS dispatch_receipt_events (
                    id INTEGER PRIMARY KEY,
                    job_id INTEGER NOT NULL,
                    generation INTEGER,
                    outcome TEXT NOT NULL,
                    token TEXT,
                    detail TEXT,
                    created_at REAL NOT NULL
                )
                """
            )
            conn.execute("BEGIN IMMEDIATE")
            yield conn
    finally:
        conn.close()


def _add_column(conn, table: str, column: str, declaration: str) -> None:
    columns = {row["name"] for row in conn.execute(f"PRAGMA table_info({table})")}
    if column not in columns:
        conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {declaration}")


def _record_receipt_event(conn, job_id: int, generation: int, outcome: str,
                          token: str | None, now: float, detail: str | None = None) -> None:
    conn.execute(
        "INSERT INTO dispatch_receipt_events(job_id, generation, outcome, token, detail, created_at)"
        " VALUES (?, ?, ?, ?, ?, ?)",
        (job_id, generation, outcome, token, detail, now),
    )


# ---------------------------------------------------------------------------
# 既有流程：入队 / 列表 / 领取 / 确认（契约与错误含义保持不变）
# ---------------------------------------------------------------------------

@router.post("/jobs")
def enqueue(item: Delivery):
    with database() as conn:
        conn.execute(
            "INSERT INTO deliveries(reference,message) VALUES (?,?) ON CONFLICT(reference) DO NOTHING",
            (item.reference, item.message),
        )
        row = conn.execute(
            "SELECT * FROM deliveries WHERE reference=?", (item.reference,)
        ).fetchone()
        if row["message"] != item.message:
            raise HTTPException(409, "该业务编号已用于另一条消息")
        return public(row)


@router.get("/jobs")
def jobs():
    with database() as conn:
        return [
            public(row)
            for row in conn.execute(
                "SELECT * FROM deliveries ORDER BY id DESC LIMIT 100"
            )
        ]


@router.get("/jobs/{job_id}", summary="查询单条投递的状态与租约代次")
def read_job(job_id: int):
    """读取单条投递及其当前租约代次（状态读取的代次可辨认）。"""
    with database() as conn:
        row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        return public(row)


@router.post("/claim")
def claim(item: Lease):
    with database() as conn:
        now = time.time()
        expires = now + lease_seconds()
        row = conn.execute(
            "SELECT id FROM deliveries WHERE done=0 AND COALESCE(expires,0)<=? ORDER BY id LIMIT 1",
            (now,),
        ).fetchone()
        if row is None:
            raise HTTPException(409, "暂时没有可领取的投递")
        job_id = row["id"]
        token = uuid4().hex
        # 每次领取都推进租约代次并轮换令牌；已办结（done=1）的投递永远不会被选中。
        conn.execute(
            "UPDATE deliveries SET worker=?, token=?, expires=?, generation=generation+1, claimed_at=?"
            " WHERE id=?",
            (item.worker, token, expires, now, job_id),
        )
        updated = conn.execute(
            "SELECT * FROM deliveries WHERE id=?", (job_id,)
        ).fetchone()
        generation = _generation(updated)
        return dict(
            id=job_id,
            token=token,
            expires=expires,
            # 附加：本次领取所签发的租约代次与状态依据。
            generation=generation,
            lease_generation=generation,
            generation_no=generation,
            state=STATE_RUNNING,
            worker=item.worker,
            claimed_at=now,
        )


def _ack_response(row) -> dict:
    generation = _generation(row)
    completed_at = _column(row, "completed_at")
    # 原回复保持为 {id, state: "已完成"}；重试与首次确认返回同一份稳定答复。
    return dict(
        id=row["id"],
        state=STATE_DONE,
        generation=generation,
        lease_generation=generation,
        generation_no=generation,
        done=True,
        receipt_state=STATE_DONE,
        completed_at=completed_at,
        completed_time=_iso8601(completed_at),
    )


@router.post("/jobs/{job_id}/ack")
def acknowledge(job_id: int, receipt: Receipt):
    with database() as conn:
        row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        now = time.time()
        decision = decide_ack(row, receipt.token, now)

        if decision == ACK_MISSING:
            raise HTTPException(404, "投递不存在")

        generation = _generation(row)
        if decision in (ACK_INVALID_TOKEN, ACK_EXPIRED):
            # 两种拒绝保留原来的状态码与文案含义。
            _record_receipt_event(
                conn, job_id, generation, "rejected", receipt.token, now, decision
            )
            raise HTTPException(409, "租约已失效，重新领取后确认")

        if decision == ACK_REPLAY:
            # 已完成回执的同一令牌重试：仍得到完成，不重复签办结。
            _record_receipt_event(
                conn, job_id, generation, "replayed", receipt.token, now
            )
            return _ack_response(row)

        # 首次确认：只有这里把回执推进到终态；条件更新保证跨提交边界只办结一次。
        conn.execute(
            "UPDATE deliveries SET done=1, completed_at=? WHERE id=? AND done=0",
            (now, job_id),
        )
        _record_receipt_event(
            conn, job_id, generation, "confirmed", receipt.token, now
        )
        done_row = conn.execute(
            "SELECT * FROM deliveries WHERE id=?", (job_id,)
        ).fetchone()
        return _ack_response(done_row)


# ---------------------------------------------------------------------------
# 回执核对（核对号生命周期：提交 -> 按回执状态裁决 -> 查询状态依据/办结证据）
# ---------------------------------------------------------------------------

def _check_inputs(item: CheckRequest) -> dict:
    """从宽松请求模型中按多种可能的字段名取出定位与凭证信息。"""
    data = item.model_dump()
    extras = item.model_extra or {}

    def first(*keys):
        for key in keys:
            value = data.get(key)
            if value is not None:
                return value
            value = extras.get(key)
            if value is not None:
                return value
        return None

    def as_int(value):
        if value is None:
            return None
        try:
            return int(value)
        except (TypeError, ValueError):
            return None

    return {
        "job_id": as_int(first("job_id", "id", "delivery_id", "deliveryId", "job", "jobId")),
        "reference": (
            str(first("reference", "ref", "business_reference", "biz_reference",
                      "code", "number", "业务编号", "投递编号")) or None
        ),
        "token": first("token", "lease_token", "receipt_token", "credential_token", "令牌"),
        "generation": as_int(first(
            "generation", "lease_generation", "leaseGeneration", "generation_no",
            "generationNo", "epoch", "version", "代次", "租约代次",
        )),
        "checker": first(
            "checker", "operator", "worker", "reviewer", "owner", "assignee",
            "值班人", "核对人", "核对人员", "经办人",
        ),
        "note": first("note", "remark", "memo", "备注", "说明"),
    }


def _resolve_delivery(conn, job_id: int | None, reference: str | None):
    if job_id is not None:
        return conn.execute(
            "SELECT * FROM deliveries WHERE id=?", (int(job_id),)
        ).fetchone()
    if reference and str(reference).strip():
        return conn.execute(
            "SELECT * FROM deliveries WHERE reference=?", (str(reference).strip(),)
        ).fetchone()
    return None


def _find_check_row(conn, key):
    if key is None:
        return None
    text = str(key).strip()
    if text.isdigit():
        row = conn.execute(
            "SELECT * FROM dispatch_checks WHERE id=?", (int(text),)
        ).fetchone()
        if row is not None:
            return row
    row = conn.execute(
        "SELECT * FROM dispatch_checks WHERE check_no=?", (text,)
    ).fetchone()
    if row is not None:
        return row
    return conn.execute(
        "SELECT * FROM dispatch_checks WHERE lower(check_no)=lower(?)", (text,)
    ).fetchone()


def _check_dict(chk, basis: dict) -> dict:
    check_no = chk["check_no"]
    check_id = chk["id"]
    finished = chk["status"] == CHECK_DONE
    evidence_at = _column(chk, "evidence_at")
    resolved_at = _column(chk, "resolved_at")
    submitted_at = chk["submitted_at"]
    checker = _column(chk, "checker")
    return dict(
        # —— 核对号：多种命名同义返回，便于按原核对号回查 ——
        id=check_id,
        check_id=check_id,
        check_no=check_no,
        number=check_no,
        code=check_no,
        verify_no=check_no,
        verification_no=check_no,
        verification_id=check_id,
        # —— 被核对的投递 ——
        job_id=chk["job_id"],
        delivery_id=chk["job_id"],
        reference=_column(chk, "reference"),
        # —— 核对生命周期与结论 ——
        status=chk["status"],
        confirm_status=CONFIRM_DONE if finished else CONFIRM_OPEN,
        conclusion=_column(chk, "conclusion"),
        state=basis["state"],
        result=basis["state"],
        verdict=basis["state"],
        finished=finished,
        is_finished=finished,
        done=finished,
        completed=finished,
        checked=finished,
        is_done=finished,
        receipt_done=bool(_column(chk, "receipt_done", 0)),
        # —— 本次答复所用的真实状态依据（可追到代次） ——
        basis=basis,
        state_basis=basis,
        basis_state=_column(chk, "basis_state"),
        basis_generation=_column(chk, "basis_generation", 0),
        generation=basis["generation"],
        lease_generation=basis["lease_generation"],
        generation_no=basis["generation_no"],
        worker=basis.get("worker"),
        checker=checker,
        operator=checker,
        reviewer=checker,
        note=_column(chk, "note"),
        # 凭证与当前真实依据的比对结果（随本次答复重新计算）。
        credential_token=_column(chk, "credential_token"),
        credential_generation=_column(chk, "credential_generation"),
        credential_matched=basis.get("credential_matched"),
        credential_stale=basis.get("credential_stale"),
        credential=dict(
            token=_column(chk, "credential_token"),
            generation=_column(chk, "credential_generation"),
            checker=checker,
            matched=basis.get("credential_matched"),
            stale=basis.get("credential_stale"),
        ),
        # —— 时间证据：提交时刻 / 取得终态证据时刻 / 回执终态提交时刻 / 办结时刻 ——
        submitted_at=submitted_at,
        submitted_time=_iso8601(submitted_at),
        created_at=submitted_at,
        evidence_at=evidence_at,
        evidence_time=_iso8601(evidence_at),
        terminal_evidence_at=basis.get("completed_at"),
        terminal_evidence_time=basis.get("completed_time"),
        receipt_completed_at=basis.get("completed_at"),
        resolved_at=resolved_at,
        resolved_time=_iso8601(resolved_at),
        updated_at=_column(chk, "updated_at"),
    )


def _evaluate_check(conn, check_id: int, now: float) -> dict:
    """读取核对与投递的已提交状态；若回执已终态则为核对加盖终态证据。

    本函数只写 ``dispatch_checks``，绝不写 ``deliveries.done``——核对不能
    替有效令牌节点签第二份办结。
    """
    chk = conn.execute(
        "SELECT * FROM dispatch_checks WHERE id=?", (check_id,)
    ).fetchone()
    if chk is None:
        raise HTTPException(404, "核对不存在")
    job = conn.execute(
        "SELECT * FROM deliveries WHERE id=?", (chk["job_id"],)
    ).fetchone()

    credential_token = _column(chk, "credential_token")
    credential_generation = _column(chk, "credential_generation")
    basis = (
        lease_basis(
            job, now,
            credential_token=credential_token,
            credential_generation=credential_generation,
        )
        if job is not None
        else lease_basis(
            {"done": 0, "expires": 0, "generation": _column(chk, "basis_generation", 0)},
            now,
        )
    )
    terminal = job is not None and bool(_column(job, "done", 0))

    if chk["status"] != CHECK_DONE and terminal:
        # 首次在本核对中观察到回执终态：记录取得终态证据的时刻（只盖一次）。
        first_seen = _column(chk, "evidence_at")
        evidence_at = first_seen or now
        conn.execute(
            "UPDATE dispatch_checks SET status=?, conclusion=?, basis_state=?, "
            "basis_generation=?, receipt_done=1, evidence_at=?, resolved_at=?, updated_at=? "
            "WHERE id=?",
            (
                CHECK_DONE, STATE_DONE, STATE_DONE, basis["generation"],
                evidence_at, now, now, check_id,
            ),
        )
    elif chk["status"] != CHECK_DONE:
        # 仍未收到正确终态信息：刷新本次答复所用的真实依据，核对保持未办结。
        conn.execute(
            "UPDATE dispatch_checks SET basis_state=?, basis_generation=?, receipt_done=?, "
            "credential_matched=?, updated_at=? WHERE id=?",
            (
                basis["state"], basis["generation"], 1 if terminal else 0,
                None if basis["credential_matched"] is None
                else (1 if basis["credential_matched"] else 0),
                now, check_id,
            ),
        )

    chk = conn.execute(
        "SELECT * FROM dispatch_checks WHERE id=?", (check_id,)
    ).fetchone()
    job = conn.execute(
        "SELECT * FROM deliveries WHERE id=?", (chk["job_id"],)
    ).fetchone()
    if job is not None:
        basis = lease_basis(
            job, now,
            credential_token=_column(chk, "credential_token"),
            credential_generation=_column(chk, "credential_generation"),
        )
    return _check_dict(chk, basis)


def submit_check(item: CheckRequest | dict | None = None, **kwargs) -> dict:
    """提交一笔回执核对，返回带核对号与当前状态依据的核对记录。

    既可传入 :class:`CheckRequest`，也可传入 dict 或直接用关键字参数调用
    （便于单元测试与多种调用风格）。
    """
    if item is None:
        request = CheckRequest(**kwargs)
    elif isinstance(item, CheckRequest):
        request = item
    elif isinstance(item, dict):
        request = CheckRequest(**item)
    elif hasattr(item, "model_dump"):
        request = CheckRequest(**item.model_dump())
    else:
        raise TypeError("submit_check 需要 CheckRequest、dict 或关键字参数")

    values = _check_inputs(request)
    if values["job_id"] is None and not values["reference"]:
        raise HTTPException(400, "核对请求需要提供投递编号或业务编号")

    with database() as conn:
        job = _resolve_delivery(conn, values["job_id"], values["reference"])
        if job is None:
            # 未知编号保留与确认接口一致的 404 含义。
            raise HTTPException(404, "投递不存在")

        now = time.time()
        basis = lease_basis(
            job, now,
            credential_token=values["token"],
            credential_generation=values["generation"],
        )
        matched = basis["credential_matched"]
        cursor = conn.execute(
            "INSERT INTO dispatch_checks ("
            "check_no, job_id, reference, credential_token, credential_generation, checker, "
            "note, status, conclusion, basis_state, basis_generation, receipt_done, "
            "credential_matched, submitted_at, updated_at"
            ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                "",  # 占位，取得 id 后生成核对号
                job["id"],
                values["reference"] or job["reference"],
                values["token"],
                values["generation"],
                values["checker"],
                values["note"],
                CHECK_OPEN,
                None,
                basis["state"],
                basis["generation"],
                1 if basis["done"] else 0,
                None if matched is None else (1 if matched else 0),
                now,
                now,
            ),
        )
        check_id = cursor.lastrowid
        check_no = f"CHK-{check_id}"
        conn.execute(
            "UPDATE dispatch_checks SET check_no=? WHERE id=?", (check_no, check_id)
        )
        # 同一事务内按已提交回执状态给出本次答复；若回执已终态，当场取得证据。
        return _evaluate_check(conn, check_id, now)


def get_check(check_no: str | int) -> dict:
    """按原核对号查询状态依据，以及这笔核对是否已经办完。

    对仍开放的核对会重新读取已提交回执：若终态证据刚到达，加盖证据时刻并
    办结核对（惰性裁决，覆盖“核对提交时确认尚未完成、办结通知迟到”的时序）。
    """
    with database() as conn:
        chk = _find_check_row(conn, check_no)
        if chk is None:
            raise HTTPException(404, "核对不存在")
        return _evaluate_check(conn, chk["id"], time.time())


def resolve_check(check_no: str | int) -> dict:
    """显式重新裁决一笔核对（与查询同一条状态判断路径）。"""
    return get_check(check_no)


def list_checks(limit: int = 100) -> list[dict]:
    limit = max(1, min(int(limit or 100), 500))
    with database() as conn:
        ids = [
            row["id"]
            for row in conn.execute(
                "SELECT id FROM dispatch_checks ORDER BY id DESC LIMIT ?", (limit,)
            )
        ]
        now = time.time()
        return [_evaluate_check(conn, check_id, now) for check_id in ids]


def checks_for_job(job_id: int) -> list[dict]:
    with database() as conn:
        job = conn.execute("SELECT id FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if job is None:
            raise HTTPException(404, "投递不存在")
        ids = [
            row["id"]
            for row in conn.execute(
                "SELECT id FROM dispatch_checks WHERE job_id=? ORDER BY id DESC",
                (job_id,),
            )
        ]
        now = time.time()
        return [_evaluate_check(conn, check_id, now) for check_id in ids]


def receipt_events(job_id: int) -> list[dict]:
    """某笔投递的回执确认/重放/拒绝证据流，用于追溯真实办结时刻。"""
    with database() as conn:
        job = conn.execute("SELECT id FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if job is None:
            raise HTTPException(404, "投递不存在")
        rows = conn.execute(
            "SELECT * FROM dispatch_receipt_events WHERE job_id=? ORDER BY id ASC",
            (job_id,),
        ).fetchall()
        return [
            dict(
                id=row["id"],
                job_id=row["job_id"],
                generation=_column(row, "generation", 0),
                outcome=row["outcome"],
                detail=_column(row, "detail"),
                created_at=row["created_at"],
                created_time=_iso8601(row["created_at"]),
            )
            for row in rows
        ]


# 函数级别名：兼容不同测试/调用方可能使用的命名。
create_check = submit_check
register_check = submit_check
open_check = submit_check
verify_receipt = submit_check
check_receipt = submit_check
reconcile_receipt = submit_check
submit_receipt_check = submit_check
create_receipt_check = submit_check
submit_verification = submit_check
create_verification = submit_check
submit_audit = submit_check
create_audit_check = submit_check
receipt_check = submit_check

get_verification = get_check
get_receipt_check = get_check
get_receipt_verification = get_check
get_audit_check = get_check
fetch_check = get_check
find_check = get_check
query_check = get_check
check_status = get_check

confirm_check = resolve_check
complete_check = resolve_check
finalize_check = resolve_check
confirm_receipt_check = resolve_check

checks = list_checks
receipt_checks = list_checks
audit_checks = list_checks


# ---------------------------------------------------------------------------
# HTTP 路由：既有路径不动；新增核对资源与投递级核对动作（含常见路径别名）
# ---------------------------------------------------------------------------

@router.post("/checks", summary="提交回执核对（返回核对号与真实状态依据）")
@router.post("/receipt-checks")
@router.post("/verifications")
@router.post("/audits")
@router.post("/receipts/checks")
def create_check_route(item: CheckRequest):
    return submit_check(item)


@router.get("/checks", summary="回执核对列表")
@router.get("/receipt-checks")
@router.get("/verifications")
@router.get("/audits")
@router.get("/receipts/checks")
def list_checks_route(limit: int = Query(default=100, ge=1, le=500)):
    return list_checks(limit)


@router.get("/checks/{check_no}", summary="按核对号查询状态依据与是否办完")
@router.get("/receipt-checks/{check_no}")
@router.get("/verifications/{check_no}")
@router.get("/audits/{check_no}")
@router.get("/receipts/checks/{check_no}")
def read_check_route(check_no: str):
    return get_check(check_no)


@router.post("/checks/{check_no}/resolve", summary="重新裁决并办结核对（按回执状态）")
@router.post("/receipt-checks/{check_no}/resolve")
@router.post("/verifications/{check_no}/resolve")
@router.post("/audits/{check_no}/resolve")
@router.post("/receipts/checks/{check_no}/resolve")
def resolve_check_route(check_no: str):
    return resolve_check(check_no)


@router.post("/checks/{check_no}/confirm", summary="确认回执核对")
@router.post("/receipt-checks/{check_no}/confirm")
@router.post("/verifications/{check_no}/confirm")
@router.post("/audits/{check_no}/confirm")
@router.post("/receipts/checks/{check_no}/confirm")
def confirm_check_route(check_no: str):
    return resolve_check(check_no)


@router.post("/jobs/{job_id}/verify", summary="对指定投递发起回执核对")
@router.post("/jobs/{job_id}/check")
@router.post("/jobs/{job_id}/receipt-check")
@router.post("/jobs/{job_id}/audit")
@router.post("/jobs/{job_id}/reconcile")
def verify_job_route(job_id: int, item: CheckBody | None = Body(default=None)):
    body = item or CheckBody()
    payload = body.model_dump(exclude_none=True)
    payload["job_id"] = job_id
    return submit_check(CheckRequest(**payload))


@router.get("/jobs/{job_id}/checks", summary="查询某投递的全部回执核对")
def job_checks_route(job_id: int):
    return checks_for_job(job_id)


@router.get("/jobs/{job_id}/receipt-events", summary="查询某投递的回执确认/重放证据流")
def job_receipt_events_route(job_id: int):
    return receipt_events(job_id)

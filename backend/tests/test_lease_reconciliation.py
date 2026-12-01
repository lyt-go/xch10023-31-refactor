"""场景化契约：租约代次、回执状态裁决与回执核对（核对号）生命周期。

覆盖任务叙述中的完整时序：
* J31 旧租约状态发起核对时，有效令牌节点刚刚办结、完成通知迟到；
* 同一令牌对已完成回执重试仍得到完成，且跨到期线仍返回原已完成回复；
* 过期租约 / 未知编号保留原有 409 / 404 含义；
* 同一租约在领取、确认、查询并发下，每个结果都可辨认所依据的租约代次；
* 换一个编号，旧状态凭证核对到达与确认、新领取并发时，原核对号可查到
  真实状态依据与办结证据，且不会给已办结投递签新租约。
"""

import os
from pathlib import Path
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

from fastapi import HTTPException

from app import dispatch_feature as df
from app.dispatch_feature import (
    CheckRequest,
    Delivery,
    Lease,
    Receipt,
    acknowledge,
    claim,
    enqueue,
    get_check,
    get_verification,
    jobs,
    submit_check,
)


class FakeClock:
    """可控时钟：dispatch_feature 通过 time.time() 读时间，patch 后全模块生效。"""

    def __init__(self, value: float = 1_000_000.0):
        self.now = float(value)
        self._lock = threading.Lock()

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> float:
        with self._lock:
            self.now += float(seconds)
            return self.now


class DispatchReconciliationTests(unittest.TestCase):
    def setUp(self):
        self.temp = self.enterContext(tempfile.TemporaryDirectory())
        self.db_path = Path(self.temp) / "deliveries.db"
        self.enterContext(
            patch.dict(os.environ, {"DISPATCH_DB": str(self.db_path)})
        )
        self.clock = FakeClock(1_700_000_000.0)
        self.time_patch = patch("app.dispatch_feature.time.time", self.clock)
        self.time_patch.start()
        self.addCleanup(self.time_patch.stop)

    # ------------------------------------------------------------------
    # 工具
    # ------------------------------------------------------------------

    def enqueue_ref(self, reference: str, message: str = "场景投递") -> dict:
        return enqueue(Delivery(reference=reference, message=message))

    def claim_job(self, worker: str = "node-01") -> dict:
        return claim(Lease(worker=worker))

    def ack_job(self, job_id: int, token: str) -> dict:
        return acknowledge(job_id, Receipt(token=token))

    def submit_old_check(self, job: dict, lease: dict, checker: str = "值班人") -> dict:
        """用领取响应里的旧租约状态（编号 + 令牌 + 代次）发起核对。"""
        return submit_check(
            CheckRequest(
                job_id=job["id"],
                reference=job["reference"],
                token=lease["token"],
                generation=lease["generation"],
                checker=checker,
            )
        )

    def assert_http(self, func, status_code: int, detail: str | None = None):
        with self.assertRaises(HTTPException) as caught:
            func()
        self.assertEqual(caught.exception.status_code, status_code)
        if detail is not None:
            self.assertEqual(caught.exception.detail, detail)
        return caught.exception

    # ------------------------------------------------------------------
    # 场景一：J31 —— 旧状态核对、迟到的完成、同令牌重试、终态证据可查
    # ------------------------------------------------------------------

    def test_j31_check_waits_for_terminal_evidence_and_replay_keeps_reply(self):
        job = self.enqueue_ref("J31", "J31 旧租约核对场景")
        self.assertEqual(job["state"], "待领取")
        self.assertEqual(job["generation"], 0)

        lease = self.claim_job("node-j31")
        self.assertEqual(lease["id"], job["id"])
        self.assertEqual(lease["generation"], 1)
        self.assertEqual(lease["state"], "执行中")
        token = lease["token"]
        self.assertAlmostEqual(lease["expires"], self.clock.now + 60)

        # 值班人拿到的是旧租约状态凭证；核对提交时，办结尚未发生。
        self.clock.advance(59)  # 仍在 60 秒租约有效期内
        check = self.submit_old_check(job, lease, checker="值班员-甲")
        check_no = check["check_no"]
        self.assertEqual(check["id"], 1)
        self.assertEqual(check["check_no"], "CHK-1")
        self.assertEqual(check["status"], df.CHECK_OPEN)
        self.assertFalse(check["finished"])
        self.assertFalse(check["done"])
        self.assertIsNone(check["evidence_at"])
        self.assertEqual(check["state"], "执行中")
        self.assertEqual(check["generation"], 1)
        self.assertEqual(check["basis"]["generation"], 1)
        self.assertTrue(check["credential_matched"])
        self.assertEqual(check["confirm_status"], "待确认")

        # 持有效令牌的节点刚刚办结（完成通知迟到：值班人手里仍是旧状态）。
        self.clock.advance(0.5)
        completed_at = self.clock.now
        first_reply = self.ack_job(job["id"], token)
        # 原已完成回复的核心键与值保持不变，并附带代次依据。
        self.assertEqual(first_reply["id"], job["id"])
        self.assertEqual(first_reply["state"], "已完成")
        self.assertEqual(first_reply["generation"], 1)
        self.assertEqual(first_reply["completed_at"], completed_at)

        # 越过到期线后用同一令牌重试：回执状态决定，仍得到原来的完成回复。
        self.clock.advance(100)
        retry_reply = self.ack_job(job["id"], token)
        self.assertEqual(retry_reply, first_reply)
        self.assertEqual(retry_reply["state"], "已完成")
        self.assertEqual(retry_reply["completed_at"], completed_at)

        # 用原核对号查询状态依据与核对是否办完：此时惰性取得终态证据。
        queried = get_check(check_no)
        self.assertEqual(queried["check_no"], check_no)
        self.assertEqual(queried["status"], df.CHECK_DONE)
        self.assertTrue(queried["finished"])
        self.assertTrue(queried["completed"])
        self.assertEqual(queried["confirm_status"], "已确认")
        self.assertEqual(queried["state"], "已完成")
        self.assertEqual(queried["basis_state"], "已完成")
        self.assertEqual(queried["generation"], 1)
        self.assertEqual(queried["basis_generation"], 1)
        # 终态证据时刻可查：核对观察到终态的时刻与回执提交时刻都在。
        self.assertIsNotNone(queried["evidence_at"])
        self.assertGreaterEqual(queried["evidence_at"], completed_at)
        self.assertEqual(queried["terminal_evidence_at"], completed_at)
        self.assertIsNotNone(queried["resolved_at"])
        # 嵌套状态依据就是本次答复所用的真实状态。
        self.assertEqual(queried["state_basis"]["state"], "已完成")
        self.assertTrue(queried["state_basis"]["done"])
        self.assertEqual(queried["state_basis"]["generation"], 1)

        # 整数核对号与其它查询别名指向同一笔核对。
        self.assertEqual(get_check(1)["check_no"], check_no)
        self.assertEqual(get_verification(check["verify_no"])["id"], 1)

        # 投递列表中的 J31 同样带代次与终态。
        listed = {row["reference"]: row for row in jobs()}
        self.assertEqual(listed["J31"]["state"], "已完成")
        self.assertEqual(listed["J31"]["generation"], 1)
        self.assertTrue(listed["J31"]["done"])

        # 证据流：一次确认 + 一次同令牌重放，没有第二份办结。
        events = df.receipt_events(job["id"])
        outcomes = [event["outcome"] for event in events]
        self.assertEqual(outcomes.count("confirmed"), 1)
        self.assertEqual(outcomes.count("replayed"), 1)
        self.assertEqual(sum(1 for e in events if e["outcome"] == "confirmed"), 1)

    def test_check_submitted_after_completion_records_evidence_immediately(self):
        job = self.enqueue_ref("J31", "办结后才发起核对")
        lease = self.claim_job("node-late")
        self.clock.advance(10)
        self.ack_job(job["id"], lease["token"])

        # 完成通知迟到：核对请求到达时回执早已终态。
        self.clock.advance(5)
        check = submit_check(
            {"reference": "J31", "token": lease["token"], "generation": 1,
             "checker": "值班员-乙"}
        )
        self.assertEqual(check["status"], "已完成")
        self.assertTrue(check["finished"])
        self.assertIsNotNone(check["evidence_at"])
        self.assertEqual(check["evidence_at"], self.clock.now)
        self.assertEqual(check["terminal_evidence_at"], self.clock.now - 5)
        self.assertEqual(check["state"], "已完成")
        self.assertEqual(check["generation"], 1)

        # 再查一次不改变首次取得证据的时刻。
        again = get_check(check["check_no"])
        self.assertEqual(again["evidence_at"], check["evidence_at"])

    # ------------------------------------------------------------------
    # 拒绝语义不变：过期租约 409、未知编号 404、旧令牌代次推进后失效
    # ------------------------------------------------------------------

    def test_expired_and_unknown_rejections_keep_original_meaning(self):
        # 未知投递编号：404 且文案不变。
        self.assert_http(lambda: self.ack_job(9999, "whatever"), 404, "投递不存在")
        self.assert_http(lambda: get_check("CHK-999"), 404, "核对不存在")
        self.assert_http(
            lambda: submit_check(CheckRequest(reference="NO-SUCH-JOB")),
            404, "投递不存在",
        )

        job = self.enqueue_ref("J-EXP", "过期与冲突")
        lease = self.claim_job("node-exp")

        # 令牌错误（即使租约未过期）：409 原文案。
        self.assert_http(
            lambda: self.ack_job(job["id"], "wrong-token"),
            409, "租约已失效，重新领取后确认",
        )

        # 越过到期线后正确令牌也被拒绝：409 原文案。
        self.clock.advance(61)
        self.assert_http(
            lambda: self.ack_job(job["id"], lease["token"]),
            409, "租约已失效，重新领取后确认",
        )

        # 重新领取推进代次：旧令牌继续被拒，新令牌确认成功且代次为 2。
        new_lease = self.claim_job("node-again")
        self.assertEqual(new_lease["generation"], 2)
        self.assertNotEqual(new_lease["token"], lease["token"])
        self.assert_http(
            lambda: self.ack_job(job["id"], lease["token"]),
            409, "租约已失效，重新领取后确认",
        )
        reply = self.ack_job(job["id"], new_lease["token"])
        self.assertEqual(reply["state"], "已完成")
        self.assertEqual(reply["generation"], 2)

        # 没有可领取投递时仍是原来的 409。
        self.assert_http(lambda: self.claim_job(), 409, "暂时没有可领取的投递")

    # ------------------------------------------------------------------
    # 场景二：换编号 J32 —— 旧凭证核对 + 新领取 + 确认并发时序，
    # 原核对号追到真实代次；已办结投递不能再签新租约
    # ------------------------------------------------------------------

    def test_second_number_stale_check_new_claim_and_no_lease_on_done(self):
        j32 = self.enqueue_ref("J32", "换一个编号的并发核对")
        j33 = self.enqueue_ref("J33", "队列里的另一条可领取投递")

        old_lease = self.claim_job("node-old")
        self.assertEqual(old_lease["id"], j32["id"])
        self.assertEqual(old_lease["generation"], 1)

        # 旧租约刚越过到期线。
        self.clock.advance(61)

        # 值班人带着旧状态凭证（J32 / 旧令牌 / 第 1 代）发起核对。
        check = submit_check(
            CheckRequest(
                reference="J32",
                token=old_lease["token"],
                generation=1,
                checker="值班员-丙",
                note="完成通知迟到，先核对",
            )
        )
        original_check_no = check["check_no"]
        self.assertEqual(check["status"], df.CHECK_OPEN)
        self.assertEqual(check["state"], "待领取")  # 旧租约已到期，尚未重新领取/办结
        # 凭证记录的是旧代次 1。
        self.assertEqual(check["credential"]["generation"], 1)
        self.assertEqual(check["credential_generation"], 1)

        # 同时发起一次新领取：J32 到期可被重新领取，代次推进到 2，令牌轮换。
        new_lease = self.claim_job("node-new")
        self.assertEqual(new_lease["id"], j32["id"])
        self.assertEqual(new_lease["generation"], 2)
        self.assertNotEqual(new_lease["token"], old_lease["token"])

        # 持有效令牌（第 2 代）的节点确认该投递。
        reply = self.ack_job(j32["id"], new_lease["token"])
        self.assertEqual(reply["state"], "已完成")
        self.assertEqual(reply["generation"], 2)
        # 同令牌重试保留原回复。
        self.assertEqual(self.ack_job(j32["id"], new_lease["token"]), reply)

        # 用原核对号查状态依据与核对办结情况。
        final_check = get_check(original_check_no)
        self.assertEqual(final_check["status"], "已完成")
        self.assertTrue(final_check["finished"])
        self.assertEqual(final_check["state"], "已完成")
        # 本次答复所用的真实状态依据是第 2 代租约（而非凭证里的旧代次 1）。
        self.assertEqual(final_check["generation"], 2)
        self.assertEqual(final_check["basis"]["generation"], 2)
        self.assertEqual(final_check["basis_generation"], 2)
        self.assertEqual(final_check["credential"]["generation"], 1)
        self.assertFalse(final_check["credential"]["matched"])
        self.assertTrue(final_check["basis"]["credential_stale"])
        self.assertIsNotNone(final_check["evidence_at"])
        self.assertEqual(final_check["terminal_evidence_at"], reply["completed_at"])

        # 已办结的 J32 不能再签新租约：下一次领取只能拿到另一条 J33。
        later = self.claim_job("node-later")
        self.assertNotEqual(later["id"], j32["id"])
        self.assertEqual(later["id"], j33["id"])
        self.assertEqual(later["generation"], 1)

        # 队列里只剩已办结的 J32 时，领取返回原有 409，而不是把 J32 重新出租。
        self.ack_job(j33["id"], later["token"])
        self.assert_http(lambda: self.claim_job("node-empty"), 409, "暂时没有可领取的投递")

        j32_now = next(row for row in jobs() if row["reference"] == "J32")
        self.assertTrue(j32_now["done"])
        self.assertEqual(j32_now["generation"], 2)

    # ------------------------------------------------------------------
    # 并发：多个领取线程串行化后拿到互不相同的投递；核对/确认竞态终态一致
    # ------------------------------------------------------------------

    def test_concurrent_claims_assign_distinct_jobs(self):
        for ref in ("C1", "C2", "C3", "C4"):
            self.enqueue_ref(ref)
        barrier = threading.Barrier(8)

        def claim_one(index):
            barrier.wait()
            try:
                return ("ok", claim(Lease(worker=f"worker-{index}")))
            except HTTPException as exc:
                return ("error", exc.status_code)

        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(claim_one, range(8)))

        successes = [payload for kind, payload in results if kind == "ok"]
        failures = [payload for kind, payload in results if kind == "error"]
        self.assertEqual(len(successes), 4)
        self.assertEqual(len(failures), 4)
        self.assertTrue(all(code == 409 for code in failures))
        self.assertEqual(len({lease["id"] for lease in successes}), 4)
        self.assertEqual({lease["generation"] for lease in successes}, {1})

    def test_concurrent_check_and_ack_reach_consistent_terminal_state(self):
        job = self.enqueue_ref("RACE", "核对与确认并发")
        lease = self.claim_job("node-race")
        barrier = threading.Barrier(2)
        captured: dict[str, object] = {}

        def run_check():
            barrier.wait()
            try:
                captured["check"] = submit_check(
                    CheckRequest(job_id=job["id"], token=lease["token"],
                                 generation=lease["generation"], checker="race-duty")
                )
            except BaseException as exc:  # noqa: BLE001 - 在线程中带回主线程断言
                captured["check_error"] = exc

        def run_ack():
            barrier.wait()
            try:
                captured["ack"] = self.ack_job(job["id"], lease["token"])
            except BaseException as exc:  # noqa: BLE001
                captured["ack_error"] = exc

        threads = [threading.Thread(target=run_check), threading.Thread(target=run_ack)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=15)
            self.assertFalse(thread.is_alive())

        self.assertNotIn("check_error", captured, captured.get("check_error"))
        self.assertNotIn("ack_error", captured, captured.get("ack_error"))
        self.assertEqual(captured["ack"]["state"], "已完成")  # type: ignore[index]

        check = captured["check"]
        final = get_check(check["check_no"])  # type: ignore[index]
        self.assertEqual(final["status"], "已完成")
        self.assertTrue(final["finished"])
        self.assertEqual(final["state"], "已完成")
        events = df.receipt_events(job["id"])
        self.assertEqual([e["outcome"] for e in events].count("confirmed"), 1)


if __name__ == "__main__":
    unittest.main()

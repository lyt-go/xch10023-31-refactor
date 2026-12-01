# 流转 · 投递中心

接收投递请求，分配可过期的执行租约并核对完成回执。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 租约代次与回执核对

每次领取都会轮换令牌并把该投递的租约代次 `generation` 加一；领取、投递查询、确认与核对响应都带回 `generation`（及同义字段 `lease_generation`），用于辨认一个结果所依据的租约代次。状态判断集中在 `app/dispatch_feature.py` 的 `lease_state` / `decide_ack`：**已提交的完成回执（`done=1`）是终态，跨到期线也由回执状态决定**——同一令牌重试确认仍返回原来的 `{id, state:"已完成"}`；未办结租约越过到期线后，正确令牌确认仍返回 409「租约已失效，重新领取后确认」，未知编号返回 404「投递不存在」，原有含义不变。

回执核对（值班人持旧租约状态核对，不代替节点办结）：

```sh
# 提交核对：可用投递数字编号 job_id 或业务编号 reference（如 J31）定位；
# token/generation 是旧状态凭证，仅用于辨认代次，不会触发办结。
curl -X POST http://127.0.0.1:8000/api/dispatch/checks \
  -H 'Content-Type: application/json' \
  -d '{"reference":"J31","token":"<旧令牌>","generation":1,"checker":"值班人"}'
# 返回核对号 check_no（如 CHK-1）、status（核对中/已完成）、finished、
# state 与 basis（本次答复所用真实状态、generation、回执状态）、evidence_at。

# 用原核对号查询状态依据，以及这笔核对是否已经办完（终态证据到达时加盖 evidence_at）。
curl http://127.0.0.1:8000/api/dispatch/checks/CHK-1
```

等价路径 `/api/dispatch/verifications`、`/api/dispatch/receipt-checks`（含 `/{check_no}` 与 `/resolve`、`/confirm`），以及投递级动作 `POST /api/dispatch/jobs/{id}/verify`。核对只读回执状态、绝不写 `done`，因此不会签第二份办结；领取事务以 `done=0` 过滤并使用 `BEGIN IMMEDIATE` 串行化，已办结投递不会再被签出新租约。租约时长可用环境变量 `DISPATCH_LEASE_SECONDS` 覆盖（默认 60）。场景化契约测试见 `backend/tests/test_lease_reconciliation.py`，随 `make test` 一起运行。

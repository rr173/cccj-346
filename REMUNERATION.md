# 稿酬结算（Royalty Settlement）

合作刊物按**刊载定稿**向创作平台结款。平台财务把回款分摊给合著者，并按银行结果结算付款。
本模块在现有创作平台进程内新增一组 HTTP 接口，独立拥有自己的 SQLite 表；它**不连接银行**，
也**不改造合作刊物收件端**——财务录入回款、退款与银行结果即可。

```
remuneration/
  db.py        结算表结构（金额一律整数分）
  db_access.py 复用平台 WAL + synchronous=FULL + BEGIN IMMEDIATE 的持久化事务
  service.py   分成 / 回款 / 退款 / 付款单状态机与整数分算法
  api.py       FastAPI 路由（由 attachment_service 应用挂载）
tests/
  test_remuneration.py       进程内回归（金额算法、幂等、并发、重启）
  test_remuneration_e2e.py   双进程端到端（真实外发确认 + 真实 syncer + 重启）
```

启动方式与平台完全一致（见 README / PUBLISHING.md）：`./run_platform.sh` 或
`uvicorn attachment_service.api:create_app --factory`。接口文档在 `/docs`，表格在
`/openapi.json`。所有金额都是**正整数分**。

---

## 1. 核心概念

| 概念 | 说明 |
|---|---|
| 定稿外发 `publish_request_id` | 平台已有的外发受理编号。只有该租户**已被合作方确认**的外发才能登记分成；撤刊、待投递、投递失败、未确认的外发都会被拒绝。 |
| 分成 `split` | 一份定稿**只登记一次**：作者编号 + 正整数万分比，合计必须恰好 `10000`。登记后不再改动。 |
| 作者编号 `author_no` | 租户内唯一标识作者；**同一作者的编号可以跨定稿复用**，账务按 `(tenant_id, author_no)` 累计。 |
| 回款 `remittance` | 一笔实收款项，必须挂在某份已确认定稿上。同一份定稿可登记**多笔独立回款**。 |
| 退款 `refund` | 指向**一笔原回款**；同一笔回款累计退款不得超过实收金额。 |
| 付款单 `payout` | 一次提交多位作者、各自本次付款金额；受理即为每行**保留**金额，等待银行逐行结果。 |
| 银行结果 `bank result` | 逐行、可乱序回报 `succeeded` / `failed`。 |

状态与守恒关系（全部以分计）：

```
gross_earned  累计净稿酬 = 累计回款分摊 − 累计退款冲回（平台零头不计入作者）
reserved      在途保留 = 已受理但银行结果未知的付款行金额之和
paid          已实付   = 银行成功的付款行金额之和
debt  (欠额)  = max(0, paid − gross_earned)      # 仅指已实付超过净稿酬的部分
available (可付余额) = max(0, gross_earned − paid − reserved)
```

## 2. 算法

### 2.1 回款分摊（整数分）

对金额 `A`、作者 `i` 的万分比 `bp_i`（`Σbp_i = 10000`）：

1. 每人先记 `base_i = floor(A · bp_i / 10000)`；
2. 合计余数 `r = A − Σbase_i`（`0 ≤ r < 作者数`）按**小数部分 `A·bp_i mod 10000` 从大到小**
   每人补 1 分；
3. 小数部分相同则按**作者编号字典序**升序优先。

整个过程只用整数乘除，结果合计严格等于 `A`。

### 2.2 退款冲回

对某笔回款（实收 `R`），某作者的原记分数 `c`，累计退款 `F`：

```
该作者累计冲回 T = floor(c · F / R)
本次只冲回        T − 上次累计冲回
```

每笔退款提交的是**本次退款金额**，服务据此计算新的 `F = 上次 F + 本次`。由于
`Σfloor(c_i·F/R) ≤ F`，退款现金与作者冲回额之间的零头差由**平台承担**，接口按每笔退款
返回 `platform_absorbed_cents` 与累计值。`F = R` 时每人的 `T = c`，该回款下所有稿酬被
全额冲回。

### 2.3 付款保留与银行结果

* 受理一张付款单时，在**一个事务内**逐行检查 `amount ≤ available(author)`；任一行不足则
  **整单拒绝**（`409 insufficient_available`，返回每行缺口），不保留任何金额。
* 受理成功即为每行保留 `amount`：`reserved += amount`。
* 银行结果逐行处理，可乱序：
  * `succeeded`：`reserved −= amount`，`paid += amount`；
  * `failed`：`reserved −= amount`，金额释放回可付余额；
  * 已结清/已失败的行收到**相同结果**：不再记账（`duplicate=true`，返回 200）；
  * 收到**相反结果**：`409 conflicting_bank_result`，不改变任何金额。
* 退款可以与在途付款并存：已受理的付款行始终按**原金额**等待银行结果。若银行随后成功，
  实付可能超过净稿酬，超出部分成为**欠额**；此后新回款先填平欠额，剩余部分才重新可付。

## 3. HTTP 接口

所有金额字段均以 `_cents` 结尾，且必须为正整数（读取接口的余额可为 0）。写请求体都带
`tenant_id` 与 `request_id`。若同时发送 `X-Tenant-Id` 请求头，则必须与请求体一致，否则
`409 tenant_mismatch`。错误响应统一为 `{"error": {"code", "message", ...}}`。

### 3.1 写接口

| 方法 | 路径 | body | 成功 |
|---|---|---|---|
| `POST` | `/v1/remuneration/splits` | `tenant_id, request_id, publish_request_id, shares[{author_no, basis_points}]` | `201` 分成 |
| `POST` | `/v1/remuneration/remittances` | `tenant_id, request_id, publish_request_id, amount_cents` | `201` 回款与逐作者分摊 |
| `POST` | `/v1/remuneration/refunds` | `tenant_id, request_id, remittance_id, amount_cents` | `201` 逐作者冲回明细 |
| `POST` | `/v1/remuneration/payouts` | `tenant_id, request_id, lines[{author_no, amount_cents}]` | `201` 付款单 |
| `POST` | `/v1/remuneration/payouts/{payout_id}/bank-results` | `tenant_id, request_id, outcome, line_no 或 author_no` | `200` 逐行结果 |

主要错误码：

| code | HTTP | 含义 |
|---|---|---|
| `publish_not_found` | 404 | 该租户没有这个外发编号 |
| `not_a_publish` | 409 | 该外发是撤刊，不是定稿 |
| `publish_not_confirmed` | 409 | 外发尚未被合作方确认 |
| `split_exists` | 409 | 该定稿已登记过分成 |
| `shares_total_mismatch` / `invalid_shares` / `duplicate_author` | 422/409 | 万分比不合法、合计不是 10000、作者重复 |
| `split_required` | 409 | 回款前必须先登记分成 |
| `refund_exceeds_remittance` | 409 | 累计退款将超过实收金额 |
| `insufficient_available` | 409 | 付款单有行余额不足（整单未受理） |
| `conflicting_bank_result` | 409 | 与已记录的银行结果相反 |
| `request_id_reuse` | 409 | 同租户同请求编号换了参数或换了操作 |
| `tenant_mismatch` | 409 | 请求头租户与请求体租户不一致 |

### 3.2 读接口

| 方法 | 路径 | 返回 |
|---|---|---|
| `GET` | `/v1/remuneration/splits?tenant_id=&publish_request_id=` | 分成、该定稿的全部回款、累计实收/退款 |
| `GET` | `/v1/remuneration/remittances/{remittance_id}?tenant_id=` | **原回款的累计退款**、可退余额、逐作者记分/累计冲回、每笔退款明细 |
| `GET` | `/v1/remuneration/payouts/{payout_id}?tenant_id=` | **付款单逐行状态**、结果统计、银行回报流水 |
| `GET` | `/v1/remuneration/authors/{author_no}?tenant_id=` | 作者的净稿酬/在途/实付/欠额/可付余额及逐笔记分 |
| `GET` | `/v1/remuneration/authors?tenant_id=` | 租户全部作者账户 |

作者账户字段：`net_earned_cents`（累计净稿酬）、`reserved_cents`（在途）、`paid_cents`
（实付）、`debt_cents`（欠额，仅已实付超过净稿酬的部分）、`available_cents`（可付余额）。

### 3.3 幂等

* 写请求编号在**租户内唯一**。完全相同的重送返回**原受理结果**与
  `Idempotent-Replayed: true`（包括原状态码，如 `201`/`200`）。
* 同编号**换参数或换操作**（例如先用它登记分成，再拿它登记回款）返回 `409 request_id_reuse`。
* 请求编号只在请求**被受理**后记账，失败请求不会占用编号。
* 银行结果额外以 `(payout_id, line_no)` 的当前状态去重：相同结果返回 200 并标
  `duplicate=true`，相反结果拒绝。

## 4. 一致性与持久化

* 所有写操作是平台同一 SQLite 文件上的单个 `BEGIN IMMEDIATE` 事务（WAL +
  `synchronous=FULL`）。因此并发受理等价于某个串行顺序：不会超发保留、不会超退。
* 回款、退款、付款行、银行结果与被更新后的作者账户余额在**同一事务**内提交；响应已返回即
  已持久化，硬杀进程后重启仍可查询。
* 登记分成只读取外发记录（`confirmed` 或已回收 `recycled` 的历史确认），不依赖源稿、冻结
  字节或合作方在线状态。换稿、撤刊、清理字节、删除源稿之后，**历史已确认定稿仍可登记、
  入账和退款**。

## 5. 典型流程（curl）

```bash
P=http://127.0.0.1:8000
# 0) 先用原有流程完成外发并轮询到 confirmed（见 PUBLISHING.md）
# 1) 为已确认定稿登记一次分成（合计 10000）
curl -s -X POST $P/v1/remuneration/splits -H 'content-type: application/json' -d '{
  "tenant_id":"acme","request_id":"split-1","publish_request_id":"pub-1",
  "shares":[{"author_no":"author-a","basis_points":5000},
            {"author_no":"author-b","basis_points":5000}]}'
# 2) 录入回款（可多笔）
curl -s -X POST $P/v1/remuneration/remittances -H 'content-type: application/json' -d '{
  "tenant_id":"acme","request_id":"remit-1","publish_request_id":"pub-1",
  "amount_cents":100001}'
# 3) 提交付款单（任一行余额不足则整单拒绝）
curl -s -X POST $P/v1/remuneration/payouts -H 'content-type: application/json' -d '{
  "tenant_id":"acme","request_id":"pay-1",
  "lines":[{"author_no":"author-a","amount_cents":40000},
           {"author_no":"author-b","amount_cents":10000}]}'
# 4) 银行逐行、乱序回报
curl -s -X POST $P/v1/remuneration/payouts/<payout_id>/bank-results \
  -H 'content-type: application/json' -d '{
  "tenant_id":"acme","request_id":"bank-1","author_no":"author-a","outcome":"succeeded"}'
# 5) 退款指向原回款，累计不得超过实收
curl -s -X POST $P/v1/remuneration/refunds -H 'content-type: application/json' -d '{
  "tenant_id":"acme","request_id":"rf-1","remittance_id":"<remittance_id>",
  "amount_cents":10000}'
# 6) 查询
curl -s "$P/v1/remuneration/remittances/<remittance_id>?tenant_id=acme"
curl -s "$P/v1/remuneration/payouts/<payout_id>?tenant_id=acme"
curl -s "$P/v1/remuneration/authors/author-a?tenant_id=acme"
```

## 6. 回归用例

```bash
./run_tests.sh
# 或：PYTHONPATH=./.pylibs:. python3 -m pytest tests/test_remuneration*.py -q
```

`tests/test_remuneration.py`（进程内，真实 SQLite + 真实 FastAPI）：

* 分成只能登记已确认定稿；万分比合计、正数、重复作者校验；同一租户换编号重复登记被拒；
* 回款分摊的“先取整、再按小数部分补分、同分按作者编号字典序”；
* 同一外发多笔回款；作者编号跨定稿累计；
* 部分退款 `floor(c·F/R)` 的差值与平台零头承担，退满后全部冲回；累计退款不得超实收；
* 付款单整单受理/整单拒绝；逐行、乱序银行结果，重复结果不改账、相反结果拒绝；
* **部分退款遇到未结清付款单**：在途保留仍按原金额，退款后余额不为负，银行成功形成欠额，
  后续收入先填平欠额再可付；
* 同租户请求编号的幂等重放与换参数/换操作拒绝；失败不占号；
* 并发付款不超保留、并发退款不超实收（与某个串行结果一致）；
* 换稿/回收/删源稿后仍可登记、入账、退款；撤刊与未确认不可登记；
* 租户隔离；重启后账务、银行结果与幂等台账仍可查。

`tests/test_remuneration_e2e.py`（双进程真实 uvicorn）：

* 真实外发经合作方确认后，全流程回款 → 付款 → 退款 → 乱序银行结果；
* 付款在途时重启平台，保留与银行结果不丢，重放仍返回原受理；
* 未确认/跨租户外发不能登记；合作方刊载不受结算流量影响。

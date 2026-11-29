# 定稿外发与合作刊物收件

在原有可续传附件服务之上新增一条**定稿外发（externalization）工作流**，并提供一个可独立
运行的**合作刊物收件服务**。两个服务各自用 SQLite + 本地文件持久化，通过 HTTP 交换定稿与
撤刊指令，都能独立重启。

```
attachment_service/   原有附件服务（未改变其语义，仅挂载新路由）
publishing/           平台侧外发工作流：定稿冻结、发件箱、后台同步器（新增）
partner_service/      独立的合作刊物收件服务（新增，可单独部署）
remuneration/         稿酬结算（分成 / 回款 / 退款 / 付款单，见 REMUNERATION.md）
tests/                单元测试 + 双进程端到端回归（丢回执 / 重启 / 迟到旧请求）
run_platform.sh       启动创作平台（附件服务 + 外发工作流）
run_partner.sh        启动合作刊物收件服务
run_tests.sh          运行全部回归
examples/partner_seed.json   合作方地址预配置示例
```

## 1. 启动

依赖装在项目内的 `.pylibs`（FastAPI、uvicorn、httpx、pytest）：

```bash
python3 -m pip install --target .pylibs fastapi uvicorn httpx pytest
```

两个服务分别开两个终端：

```bash
# 合作刊物收件服务（默认 127.0.0.1:8100，数据在 ./data/partner）
./run_partner.sh
# 等价于：
# PARTNER_ROOT=./data/partner python3 -m uvicorn partner_service.api:create_app --factory --port 8100

# 创作平台（默认 127.0.0.1:8000，数据在 ./data/platform）
./run_platform.sh
```

预配置合作方地址有两种方式：

```bash
# 方式一：启动前用种子文件（JSON 数组，见 examples/partner_seed.json）
PARTNER_SEED_FILE=./examples/partner_seed.json ./run_platform.sh

# 方式二：运行时注册
curl -s -X POST localhost:8000/v1/partners/journal-a \
  -H 'content-type: application/json' \
  -d '{"base_url":"http://127.0.0.1:8100"}'
```

两端都有交互式文档：`/docs`、`/openapi.json`，以及 `GET /healthz`。

## 2. 核心模型与保证

### 2.1 平台侧（创作平台）

* **受理即冻结**。编辑调用外发时指定租户、文章编号、`expected_revision` 和合作方。修订号
  必须与源稿当前修订一致，否则 `409 revision_conflict`。受理成功时，在**同一个受理操作内**
  把该修订的标题、有序附件清单以及真实字节以 1 MiB 分块**流式复制**到平台自己的
  `outbox/` 目录，并重新校验长度与 SHA-256。冻结副本不占租户附件容量。
* **源稿随后可改可删**。冻结完成后，源文章可以替换附件、删除，原附件也能按既有规则标记
  `pending-cleanup` 并物理清理、结算容量——这些都不影响已受理外发，因为投递只读取
  `outbox/` 里的冻结副本。
* **离线也能受理**。每个受理操作落一条发件箱记录（`queued`），后台 `OutboxSyncer`
  异步投递。编辑接口立即返回 `202`，`delivery.state` 为 `waiting_sync`；合作方持久生效后
  变为 `confirmed`。等待对方响应期间，编辑接口照常受理新操作（同步器是独立 asyncio 任务，
  HTTP 调用各自带超时，阻塞读盘放在线程池）。
* **请求标识幂等**。外发与撤刊都强制带 `request_id`。重送同一请求（参数完全相同）返回
  原始受理结果并带 `Idempotent-Replayed: true`；同一标识换参数返回
  `409 request_id_reuse`（且在任何源稿校验、字节冻结之前判定）。
* **围栏序号 `seq`**。每个 `(合作方, 租户, 文章)` 维护单调递增的 `seq`。同步器只投递每个
  目标的**最新意图**；更新的操作受理时，旧的未投递行立即标记 `stale` 并回收其冻结字节。
* **回收**。当更新的外发已被合作方确认后，旧的已确认副本可由
  `POST /v1/publishing/gc` 回收（新确认发生时也会自动尝试回收）。撤刊确认后其无字节的行
  立即回收。**元数据始终保留**，因此迟到的回执仍能被正确解释。回收后迟到的请求由合作方的
  幂等台账与围栏继续正确处理。
* **故障隔离**。每个发件箱行独立任务、独立超时、独立退避重试；某合作方不可达或某篇文章
  投递不通，不影响其他合作方/文章。
* **重启恢复**。启动时把中断在 `in_flight` 的行重置为 `queued`，并清理无数据库行的冻结
  目录；合作方侧的幂等台账保证重试安全。

### 2.2 合作方侧（收件服务）

* **围栏防乱序/防复活**。对每个 `(租户, 文章)`，只接受严格更大的 `seq`。序号不大于当前
  生效序号的请求返回 `409 stale_seq`。因此旧稿不能覆盖更新的刊载，撤刊生效后旧稿也不能
  重新出现。
* **原子可见**。定稿必须先逐块上传全部附件（`PUT /v1/ingress/blobs/...`，临时文件校验
  长度与 SHA-256 通过后才原子改名落库），再提交刊载清单
  （`POST /v1/ingress/publications`）。清单里每个条目的长度、SHA-256 都与已入库 blob
  匹配后，刊载行和有序附件行才在**同一个 `BEGIN IMMEDIATE` 事务**里替换；任何校验失败，
  原刊载结果保持不变，读者无中间态。
* **读者下载按代隔离**。每一代定稿有 `generation_id`，下载地址包含该 id。换稿或撤刊后，
  旧地址返回 `410 generation_superseded`，不再开放新下载。
* **各合作方彼此独立**。每个合作方是独立进程、独立数据库与文件目录，刊载结果互不影响。
* **引用计数 GC**。换稿/撤刊在事务内释放旧附件的 blob 引用，归零的 blob 事务后物理删除；
  崩溃遗留的 `.part` 与孤儿 blob 在启动和 `POST /v1/maintenance/gc` 时清理。
* **幂等台账**。所有变更类入口请求按 `request_id` 记账，重复请求回放原响应，同标识换参数
  返回 `409 request_id_reuse`。

### 2.3 内存与可靠性

定稿冻结、跨服务上传、读者下载全部按固定 1 MiB 分块流式处理，内存占用不随附件总字节数
增长；大文件唯一的“额外”开销是磁盘上的冻结副本。SQLite 全部 WAL +
`synchronous=FULL`，写操作走 `BEGIN IMMEDIATE` 串行事务，已确认的响应在硬杀进程后仍可
恢复。

## 3. HTTP 接口

错误响应统一为 `{"error": {"code", "message", ...}}`。

### 3.1 创作平台（附件服务，新增路由）

合作方管理：

| 方法 | 路径 | 说明 |
|---|---|---|
| `POST` | `/v1/partners/{partner_id}` | 预配置/更新合作方地址，body `{"base_url"}` |
| `GET` | `/v1/partners` | 列出已配置合作方 |

外发工作流（body 均为 JSON）：

| 方法 | 路径 | 关键字段 | 说明 |
|---|---|---|---|
| `POST` | `/v1/publishing/publishes` | `request_id, tenant_id, article_no, expected_revision, partner_id` | 受理外发并冻结定稿，返回 `202` |
| `POST` | `/v1/publishing/withdrawals` | `request_id, tenant_id, article_no, partner_id` | 撤刊（源稿已删也可用），返回 `202` |
| `GET` | `/v1/publishing/requests/{request_id}` | — | 查询受理结果与 `delivery.state`（`waiting_sync`/`confirmed`/`stale`/`failed`） |
| `GET` | `/v1/publishing/outbox?tenant_id=&article_no=` | — | 发件箱明细（seq、state、attempts、last_error 等） |
| `POST` | `/v1/publishing/gc` | — | 回收已确认且无需继续投递的冻结副本 |

外发响应示例（节选）：

```json
{
  "request_id": "pub-1",
  "accepted": true,
  "delivery": {"state": "waiting_sync", "seq": 1, "attempts": 0},
  "frozen": {"generation_id": "...", "title": "T",
             "attachments": [{"position": 0, "blob_key": "...",
                              "size_bytes": 1300, "sha256": "..."}]}
}
```

附件的上传、文章修订、容量、清理等**原有接口保持不变**，见原 README。

### 3.2 合作刊物收件服务

接收入口（平台调用；测试可用 `X-Fault: drop-response` 模拟“提交后丢回执”：
操作已持久化，但返回可重试的 503 而非成功响应）：

| 方法 | 路径 | 说明 |
|---|---|---|
| `PUT` | `/v1/ingress/blobs/{blob_key}` | 流式上传附件；头 `X-Blob-Size`、`X-Blob-SHA256`，可选 `X-Request-Id` |
| `POST` | `/v1/ingress/publications` | 原子刊载；body 含 `request_id, tenant_id, article_no, seq, title, generation_id, manifest[]` |
| `POST` | `/v1/ingress/withdrawals` | 撤刊；body 含 `request_id, tenant_id, article_no, seq` |

读者接口：

| 方法 | 路径 | 说明 |
|---|---|---|
| `GET` | `/v1/tenants/{tenant_id}/articles` | 该租户当前刊载/已撤刊文章清单 |
| `GET` | `/v1/tenants/{tenant_id}/articles/{article_no}` | 当前刊载定稿（标题 + 有序附件 + 各代下载地址） |
| `GET` | `/v1/tenants/{tenant_id}/articles/{article_no}/generations/{generation_id}/attachments/{position}/content` | 分块下载真实字节；旧代返回 410 |
| `POST` | `/v1/maintenance/gc` | 清理孤儿 blob |
| `GET` | `/v1/stats` | 刊载、blob、请求台账计数 |

## 4. 典型流程（curl）

```bash
P=http://127.0.0.1:8000   # 平台
J=http://127.0.0.1:8100   # 合作方
curl -s -X POST $P/v1/partners/journal-a -H 'content-type: application/json' \
  -d '{"base_url":"'$J'"}'

# 1) 用既有附件接口完成上传并挂到文章（修订号变为 2，详见原 README）
# 2) 外发定稿（修订号必须匹配）
curl -s -X POST $P/v1/publishing/publishes -H 'content-type: application/json' -d '{
  "request_id":"pub-1","tenant_id":"acme","article_no":"art-1",
  "expected_revision":2,"partner_id":"journal-a"}'
# 3) 轮询确认状态
curl -s $P/v1/publishing/requests/pub-1
# 4) 读者在合作方查看并下载
curl -s $J/v1/tenants/acme/articles/art-1
# 5) 撤刊（即使源稿已删除）
curl -s -X POST $P/v1/publishing/withdrawals -H 'content-type: application/json' -d '{
  "request_id":"wd-1","tenant_id":"acme","article_no":"art-1","partner_id":"journal-a"}'
```

## 5. 回归测试

```bash
./run_tests.sh
# 或：PYTHONPATH=./.pylibs:. python3 -m pytest tests -q
```

* `tests/test_partner_inbox.py`：合作方原子可见性、长度/摘要校验、幂等、重启持久化、
  旧代链接关闭、大文件分块流式、租户隔离。
* `tests/test_publishing_workflow.py`：平台受理/冻结、修订号匹配、围栏序号、撤刊入队、
  请求标识幂等与换参数拒绝、合作方独立围栏（同步器关闭，纯状态机）。
* `tests/test_publishing_e2e.py`：**双进程**真实 uvicorn 端到端，覆盖
  * 正常外发与读者真实字节；
  * 源稿改、删、清理后外发不受影响，且仍可撤刊；
  * 请求标识重放与换参数拒绝；
  * **合作方离线时受理**、恢复后自动同步，期间编辑接口保持可用；
  * **丢回执**：`X-Fault: drop-response` 让合作方在持久化提交后返回 503（而非成功
    响应），平台重试并凭幂等台账得到原始受理结果；
  * **重启**：平台在投递途中重启后继续投递并最终确认；
  * **迟到旧请求/乱序**：旧 `seq` 的刊载不能覆盖新稿、撤刊后不能复活，旧下载地址 410；
  * **回收**：确认被替换后冻结副本被回收、元数据保留，迟到请求仍被正确拒绝；
  * 某合作方不可达不阻塞其他可达合作方。

端到端用例通过 `tests/_run_uvicorn.py` 以 `python -I` 语义启动子进程，仅显式注入项目与
`.pylibs` 路径，数据目录位于 pytest 临时目录，不会贡献可导入模块。

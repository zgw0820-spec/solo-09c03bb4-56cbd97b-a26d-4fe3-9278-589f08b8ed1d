# 交付说明：Indexed Job 分片结果放行核对服务（Shard Gate）

日期：2026-12-07　分支：`main`（工作区新增/修改交付文件，未提交；按约定不主动 commit）

---

# 第二轮交付：紧急发版并行名额交接 API（本次任务）

## H1. 需求与实现逐条对照

| 需求（原文要点） | 实现位置 | 状态 |
|---|---|---|
| 新增交接 API，提交操作号、名额数及源/目标 Indexed Job 的命名空间、名称、UID | `POST /api/v1/handovers`（别名 `/api/v1/handover`）；`app/models.py::HandoverCreateIn`（嵌套 `source/target` 或扁平 `source_*`/`target_*`；`amount` 兼容 `quota/slots_requested/count`）；`app/main.py` 路由 | ✅ |
| 两边都须在运行 | `app/handover_rules.py::job_run_state`（无 Complete/Failed=True 条件、`spec.suspend!=true`）；创建预检与每批推进前双重 `_read_and_guard`；不满足 → 409 `*_job_finished`（创建）或落 `stopped`（推进中） | ✅ |
| 每个 Job 同时只能参加一笔交接 | `handover_job_locks` 表 `PRIMARY KEY(namespace, job_name)` + `BEGIN IMMEDIATE` 插入；源/目标两把锁；活动单 `in_progress/awaiting_confirmation` 持锁，`completed/stopped` 释放；冲突 409 `job_already_in_handover`（带 `locked_by`） | ✅ |
| 期间只由该接口改 parallelism | 全仓唯一 Job 写路径是 `K8sClient.patch_job_parallelism`，仅被 `handover_service` 调用；无其他 PATCH/PUT Job 端点；写入用绝对目标值收敛 | ✅ |
| 源 Job 按申请数降限，至少留一个名额 | 每批 `s_desired = source_original - (transferred + batch)`；创建校验 `amount <= source.parallelism - 1`（400 `amount_exceeds_releasable` 带 `max_releasable`）；服务内再兜底 `s_desired>=1`，否则停止 | ✅ |
| 占用数取当前上限与未结束 Pod 数的较大值，退出中的 Pod 也算 | `handover_rules.compute_occupancy`：`occupied_slots=max(parallelism_cap, non_terminated_pod_count)`；`pod_is_ended` 仅认 phase Succeeded/Failed；带 `deletionTimestamp` 且未终态的退出中 Pod 计入并单列 `terminating_pod_count`；快照随响应返回 | ✅ |
| 目标最多接收源从原上限腾出的名额，可分批接收 | 累计确认 `transferred<=amount<=源原上限-1`；目标绝对值 `target_original + 累计已转`；`batch_size`/`POST .../advance {"slots":n}` 分批；响应顶层 `transferred`（已转）/`pending`（待转）+ `in_flight/unconfirmed_slots` | ✅ |
| 响应列出已转、待转数量 | 所有快照含 `amount/transferred/pending/confirmation_pending`，每批 steps 与 events | ✅ |
| 写入须带 UID 前置条件 | 写入前实时 GET 复核提交 UID==集群 UID；PATCH merge-patch 体带 `metadata.uid` + `metadata.resourceVersion`；`mock_k8s/server.py::patch_job` 强制校验，不符 409 `UIDPreconditionFailed/ResourceVersionConflict`；客户端 `PreconditionFailed` 映射 | ✅ |
| 发现任一 Job 消失、换 UID 或结束就停止交接 | 每次推进重读双方；404→`*_job_gone`、UID 不符→`*_uid_changed`、终态/suspend→`*_job_finished`；`HandoverStore.stop_handover` 落 `stopped`+`stop_reason/stop_detail`、中止未决步骤、释放锁、写审计事件；停止后再推进幂等返回 stopped | ✅ |
| 写入回包超时标为待确认 | 写请求独立超时 `K8S_WRITE_TIMEOUT_SECONDS`（默认 4，Compose/run_local=3）；超时/传输/5xx → 腿 `uncertain(error_type=write_timeout)`、步骤 `uncertain`、单 `awaiting_confirmation`，计数不变；HTTP 200 业务状态表达 | ✅ |
| 重启后仍可凭同号同参数续办 | 全部状态在 SQLite（同 `DB_PATH`）；同 `operation_id`+参数指纹（sha256 of 规范化业务参数）匹配 → `advance` 复用未决步骤对账；本机真实杀进程重启 API 实测通过（见 H4） | ✅ |
| 已经转入的名额只算一次 | 批次在单 `BEGIN IMMEDIATE` 事务内 `step→committed` + `transferred+=slots`，条件更新防重复；超时批续办先读集群对账（已落地则 `observed_reconcile`，不重发 PATCH）；测试覆盖超时对账、重启、重放 | ✅ |
| 同号换参数须拒绝 | 指纹不一致 → 409 `operation_id_param_mismatch`，响应带 `existing_params/submitted_params`；改 amount 或任一 UID 均拒绝（测试 + 演示断言） | ✅ |
| 用现有 Docker Compose 启动服务和 K8s 样例端 | 复用同一 `docker-compose.yml`：新增 API `K8S_WRITE_TIMEOUT_SECONDS=3` 与 `demo-handover` profile 一次性容器（`python scripts/demo_handover.py`）；Dockerfile 已 COPY scripts；YAML/语义断言通过（本沙箱仍无 Docker 守护进程，未实际 build，见 H6） | ✅ 交付件；本机以与 Compose 完全相同的 uvicorn 命令双进程实测 |
| 附 API 请求演示 Pod 延迟退出和目标提额后回包超时 | `scripts/demo_handover.py`（59 项断言）+ `scripts/demo_handover_curl.sh`；mock 新增 terminate/finish、patch-delay、swap-uid、delete 控制与 handover 场景；本机实跑 59/59 通过，超时实测 elapsed=3.0s vs 故障延迟 8s | ✅ 实测 |
| 交付前核对改动并自测，写清功能/结果/剩余工作 | `pytest -q` 49 passed（新增 20）；原 `scripts/demo.py` 67/67 回归；两个 curl 脚本 `bash -n` + handover curl 实跑 exit 0；本文件 H3–H6 | ✅ |

## H2. 新增/改动文件

**新增**
- `app/handover_rules.py`：纯规则——`compute_occupancy`（占用口径）、`pod_is_ended/pod_is_terminating/count_*`、`job_run_state`、`is_indexed_job`、`validate_batch_size`。
- `app/handover_store.py`：`HandoverStore` + 4 张表（`handovers / handover_steps / handover_events / handover_job_locks`）；创建带锁事务、步骤原子提交计数、uncertain 标记、stop 收尾、重置。
- `app/handover_service.py`：状态机与编排——参数指纹、快照、双方读取/守护、单腿写入（前置重试一次）、批次驱动、超时待确认对账、创建/同号续办；进程内 per-op 锁串行化。
- `tests/test_handover.py`：20 个用例（含可写 Fake K8s、MockTransport 客户端测试、mock 端 TestClient 集成、FastAPI 路由 TestClient）。
- `scripts/demo_handover.py`：59 项断言的端到端演示（仅标准库）。
- `scripts/demo_handover_curl.sh`：逐条 curl 人工演示。

**改动**
- `app/models.py`：`HandoverJobRefIn / HandoverCreateIn / HandoverAdvanceIn`（别名、扁平字段、模型级校验）。
- `app/k8s_client.py`：新增 `PreconditionFailed`；`K8sClient` 增加 `write_timeout` 与 `patch_job_parallelism(..., expected_uid, expected_resource_version)`，写超时归类 `write_timeout`。
- `app/config.py`：`K8S_WRITE_TIMEOUT_SECONDS`（默认 4.0）。
- `app/main.py`：实例化 `HandoverStore`；注册交接路由（含多个语义别名）、`POST /api/v1/admin/handovers/reset`；meta 增加交接规则与端点清单；版本 1.1.0。
- `mock_k8s/seeds.py`：`make_pod` 支持 `deletionTimestamp/gracePeriod`；新增 `handover` 场景（源 6 上限/5 Running+2 Succeeded，目标 2 上限/2 Running）并纳入 `all`（现 5 Job / 19 Pod）。
- `mock_k8s/server.py`：新增 Job PATCH（UID/RV 前置强制、parallelism 校验、RV 递增、应用后延迟回包故障）；新增 `patch-delay / swap-uid / delete-job / pod-terminate / pod-finish` 控制；reset 清理定时器与故障；`/_mock/state` 增补 parallelism/resourceVersion/terminating；PATCH 为同步线程池路由，延迟 sleep 不阻塞事件循环（对账 GET 可并发处理）。
- `docker-compose.yml`：API 加写超时环境；新增 `demo-handover` 服务（profiles `demo`,`handover-demo`）。
- `scripts/run_local.sh`：导出 `K8S_WRITE_TIMEOUT_SECONDS=3`。
- `README.md`：新增「4) 并行名额交接 API」完整文档、场景表、自测计数、RBAC patch 权限、Compose/本地演示命令。

## H3. 自动化测试结果（本工作区真实执行）

环境同第一轮：Debian 12 沙箱、Python 3.11.2、无 pip/venv，已用 get-pip 将
`fastapi==0.115.6 / uvicorn==0.34.0 / httpx==0.28.1 / pytest==8.3.4 / pyyaml` 等装入
`/tmp/pylibs`（仅本机自测，不污染仓库）。

```
$ PYTHONPATH=/tmp/pylibs python3 -m pytest tests/ -q
49 passed, 2 warnings in ~2.1s
```

- 原有 29 个用例全部保持通过（核对规则、SQLite、API、种子集成），证明扩展 mock/模型/路由无回归。
- 新增 20 个交接用例覆盖：占用 max 口径与退出中计数；Job 运行态/挂起/终态识别；一次性完成与
  UID 前置报文；分批绝对值序列；名额保底（amount=cap 被 400、cap-1 成功到 1）；创建时 UID 不符/
  Job 结束/挂起/消失；同号同参重开 DB 续办且总写入腿=6、不重复计数；同号换 amount/UID 409；
  Job 锁互斥与完成后释放；**目标写超时→awaiting→对账 observed_reconcile 只计一次、不重发 PATCH**；
  源写超时对账继续目标；预检控制面失联 503 后恢复；推进中换 UID/删 Job/Job 失败三种停止；
  真实 `K8sClient` + `httpx.MockTransport` 的 PATCH 报文/409 映射/写超时映射；
  mock 端 TestClient 的 PATCH 前置与全部控制接口；FastAPI 路由全生命周期、别名、422、锁 409、admin 重置。
- 全部 Python 文件 `py_compile` 通过；两个 shell 脚本 `bash -n` 通过；`docker-compose.yml`
  PyYAML 解析 + 关键语义断言通过（4 服务、健康依赖、环境变量、profile、命令、卷）。

## H4. 端到端实测（与 Compose 相同的 uvicorn 模块命令直跑双进程）

- 样例端：`PYTHONPATH=/tmp/pylibs python3 -m uvicorn mock_k8s.server:app --host 127.0.0.1 --port 8080`
  → `/healthz` 200；`/_mock/state` = 5 Job / 19 Pod（含 low-priority-build、artifact-check）。
- API：`DB_PATH=/tmp/ho-live/shard-final.db K8S_API_BASE=http://127.0.0.1:8080
  K8S_WRITE_TIMEOUT_SECONDS=3 ... uvicorn app.main:app --port 8000` → `/healthz` 200
  （version 1.1.0），`/openapi.json` 含 4 个 handover 路径与 3 个 Handover schema。
- **交接演示**：`python3 scripts/demo_handover.py`（最终代码、全新 DB）→ 退出码 0，
  **合计 59 项断言全部通过**（日志 `/tmp/ho-live/demo-handover-final.log`；首轮日志
  `/tmp/ho-live/demo-handover-run1.log` 同样 59/59）。关键实测数字：
  - 批次 1：创建即转，`transferred=1/pending=3`，源 6→5、目标 2→3，占用
    `{cap:5, non_terminated:5, terminating:2, occupied:5}`；
  - 超时批：故障延迟 8s、API 写超时 3s，advance 请求实测 `elapsed=3.0s < 8.0s` 返回
    `awaiting_confirmation`，步骤 `uncertain/write_timeout`，`transferred` 仍 1；
    同时查 mock 状态目标 parallelism 已为 4（写入生效）；
  - 对账批：再 advance 双腿 `observed_reconcile`，`transferred=2`，目标腿未产生新 PATCH；
  - 批次 3（两个退出中 Pod 未结束）：源 4→3，占用 `occupied=max(3,5)=5`；
    `/finish` 后两个 Pod Succeeded；批次 4 完成：源 6→**2**、目标 2→**6**，
    `transferred=4/pending=0/completed`，占用回落 `{non_terminated:3, occupied:3}`；
  - 同号同参重放计数与集群值不变；同号 amount=3 → HTTP 409
    `operation_id_param_mismatch`；
  - 第二幕：锁冲突 HTTP 409 `job_already_in_handover`（locked_by=HO-DEMO-LOCK-001）；
    swap-uid 后 advance → `stopped/source_uid_changed`，明细
    expected=`44444444-…-404`、actual=`99999999-…`；停止后再推进幂等 stopped；
    用新 UID 建 `HO-DEMO-NEW-UID` amount=1 → completed。
- **重启续办实测（真实杀进程）**：注入目标 8s 延迟故障后创建 `HO-RS-UNC`（amount=2,batch=1）
  → `awaiting_confirmation/transferred=0`、step `uncertain`、两把锁落 SQLite；
  `pkill -f 'uvicorn app.main:app'` 杀掉 API（后台任务确认退出），用**同一 DB 文件**
  `/tmp/ho-live/shard.db` 重启 API；GET 单仍为 `awaiting_confirmation/transferred=0`；
  同号同参 POST → 续办对账，step1 双腿 `observed_reconcile`、`transferred=1`（只计一次）；
  advance 第二批 → `completed/transferred=2`，集群源=4/目标=4，锁数=0。
- **回归**：`python3 scripts/demo.py` → 退出码 0，原 **67 项断言全部通过**
  （`/tmp/ho-live/demo-original.log`）；`bash scripts/demo_handover_curl.sh` → 退出码 0
  （`/tmp/ho-live/demo-handover-curl.log`），含 409 与 stopped 段落；API 日志
  `Traceback/ERROR` 计数为 0，仅见预期的 409 访问记录。

## H5. 自测中发现并处理的问题

1. 停止快照的 `stop_detail` 初版把人类消息字符串写进结构化列，测试断言
   `stop_detail.expected_uid` 报 `string indices must be integers` → 改为该列存结构化
   JSON（`handover_row_to_dict` 解析，旧文本兜底 `{"message": ...}`），人类消息走
   `last_error`，快照 message 同步改用 `last_error`。
2. 保底用例复用已被前一笔交接改过上限的共享 Fake 集群，导致 `max_releasable` 断言不符
   → 超额拒绝用例改用全新集群（语义本就应在 cap=6 的初始态校验）。
3. `_write_leg` 初版异常分支有重复 `except ControlPlaneUnavailable` 结构 → 重构为
   清晰的「首次写 → JobNotFound/UID 前置停止 / RV 冲突刷新重试一次 / 传输未知标 uncertain」。
4. mock PATCH 若用 `async def` + `time.sleep` 会阻塞事件循环、延迟对账 GET → 改为同步
   `def`（FastAPI 线程池执行），且在锁外 sleep、锁内 deepcopy 返回对象。
5. pydantic 2.14 对 `Field(validation_alias=AliasChoices(...))` 发
   `UnsupportedFieldAttributeWarning`（功能经测试与实跑验证别名生效：`quota`→amount、
   `batch_size`→slots）；不影响行为，保留文档化的别名用法。

## H6. 剩余工作 / 局限（如实说明）

1. **本沙箱仍无 Docker 守护进程 / docker compose 二进制**（`which docker` 无结果），
   未执行 `docker compose up --build` 与 `--profile handover-demo run`。已用与 Compose
   完全相同的镜像内启动命令（uvicorn 模块、127.0.0.1 端口、相同环境变量
   `K8S_API_BASE/K8S_WRITE_TIMEOUT_SECONDS/DB_PATH`）在本机双进程完成全部端到端实测，
   并对 compose YAML 做了语义断言。请在有 Docker 的环境执行：
   ```bash
   docker compose up --build -d
   docker compose --profile handover-demo run --rm demo-handover   # 期望 59 项断言全过
   docker compose --profile demo run --rm demo                      # 期望原 67 项断言全过
   ```
2. **未对接真实 Kubernetes 集群的交接写路径**：客户端按标准 batch/v1 路径实现，读路径已在
   第一轮验证过 SA token/CA 自动发现；但 PATCH 的 `metadata.uid/resourceVersion` 合并补丁
   前置是按样例端契约实现（真实 K8s 中 UID 不可变、RV 乐观并发主要在 PUT 全量更新上生效）。
   上集群前建议按 README RBAC 授予 jobs `patch/update`，并把写改为
   「GET 全量 → 改 parallelism → PUT 带 resourceVersion」或 JSON-Patch `test /metadata/uid`；
   服务层的写入前 UID 复核、超时对账、幂等计数与状态机无需改动。
3. **单实例 SQLite 假设**：per-op 进程锁 + SQLite 事务保证单副本下计数正确；多副本部署应换
   PostgreSQL 并用行级锁/唯一操作号表，或把交接编排放到单一 leader。
4. **生产加固仍待做**（与第一轮一致）：交接端点鉴权与审批流、操作号/参数的审计导出已有
   `handover_events` 但未接外部 SIEM、Prometheus 指标（待确认数/停止原因/批次延迟）、
   交接与发布门禁的流水线联动、真实 Job 降限后 running/terminating Pod 的 draining 行为
   联调（样例以合成 Pod 精确构造了退出中窗口）。
5. 所有改动仍在工作区未提交（仓库仅有初始 archive 提交）；如需提交，我可以按规范新建分支
   并提交，commit message 带 `Co-Authored-By: Claude Code <noreply@anthropic.com>` 署名。

## H7. 复现实验最短路径（本轮新增）

```bash
pip install -r requirements-dev.txt
pytest -q                                  # 49 passed

# 无 Docker：两个终端（或 bash scripts/run_local.sh）
PYTHONPATH=<含依赖的 site-packages> python3 -m uvicorn mock_k8s.server:app --host 127.0.0.1 --port 8080 &
DB_PATH=/tmp/ho.db K8S_API_BASE=http://127.0.0.1:8080 K8S_WRITE_TIMEOUT_SECONDS=3 \
  python3 -m uvicorn app.main:app --host 127.0.0.1 --port 8000 &
python3 scripts/demo_handover.py           # 59 项断言全过
bash scripts/demo_handover_curl.sh         # 人工 curl 对照

# Docker（有守护进程的环境）
docker compose up --build -d
docker compose --profile handover-demo run --rm demo-handover
```

服务地址：API `http://127.0.0.1:8000`（Swagger `/docs`，交接标签），样例端
`http://127.0.0.1:8080`（状态 `/_mock/state`）。

---

# 第一轮交付：Indexed Job 分片结果放行核对服务（历史报告）

## 1. 需求与实现对照

| 需求 | 实现位置 | 状态 |
|---|---|---|
| FastAPI 接收 Pod 上报摘要，接收后可暂存 | `app/main.py` `POST /api/v1/reports`；`app/db.py` SQLite（`reports` 当前态 upsert + `report_events` 追加留痕） | ✅ |
| 核对时从 Kubernetes API 获取 Job 预期索引与 Pod 状态 | `app/k8s_client.py`（标准 `batch/v1 Jobs`、`v1 Pods?labelSelector=job-name=`）；`app/service.py` 编排 | ✅ |
| 只计 UID、Job 归属、索引相符的成功 Pod | `app/reconcile.py`：`_report_matches_successful_pod`、`pod_belongs_to_job`（ownerReferences.uid 或 `controller-uid`/`batch.kubernetes.io/controller-uid` 标签）、`parse_pod_index`（稳定/alpha 两个注解键）、`is_succeeded_pod`（phase=Succeeded 且容器退出码 0） | ✅ |
| 即使 Job 已完成，每个预期索引仍须有成功 Pod | 预期索引取 `spec.completions`（Indexed，回退 parallelism/1）；不采信 `status.conditions Complete`，逐索引查成功 Pod；`gap` 场景与单测覆盖 | ✅ |
| 同索引成功 Pod 全部报齐、摘要一致才算齐且一致 | 每索引枚举全部成功 Pod 逐一匹配报告；按 digest 分组；缺报→`missing_report_pods`，多 digest→`summary_conflicts`/`conflicting_pods` | ✅ |
| 响应列出缺结果索引、缺报/冲突 Pod | `missing_result_indices`、`missing_report_pods`、`conflicting_pods`、`summary_conflicts`，另附 `unmatched_reports`（UID 不存在/归属不符/索引不符/非成功/超范围等原因） | ✅ |
| 控制面失联返回待核实，仍可接收摘要 | `ControlPlaneUnavailable`（连接拒绝/超时/5xx）→ `pending_verification` + `UNVERIFIED`（HTTP 200 业务结论）；上报路由不依赖 K8s，失联中实测 201 | ✅ |
| Docker Compose 启动服务 + 本地 K8s 样例端 | `Dockerfile`（单镜像双 command）、`docker-compose.yml`（`k8s-sample` + `shard-verify-api` + 可选 `demo` 一次性容器，健康检查、命名卷、端口仅绑 127.0.0.1）、`mock_k8s/`（同构 K8s API + late/retry/gap 场景 + outage 控制） | ✅ 交付件完成；本沙箱无 Docker 守护进程，未实际 build（见第 4 节） |
| API 演示：迟报补齐 / 同索引重试冲突 / 断连恢复 | `scripts/demo.py`（67 项断言，标准库）、`scripts/demo_curl.sh`（逐条 curl）、Compose `demo` profile | ✅ 本机实测通过 |
| 交付前核对改动并自测，说明实现/结果/待办 | `tests/`（29 用例）、本文件、`README.md` | ✅ |

## 2. 核对结论模型

- `verification_status`：`complete_consistent`（门禁 `RELEASE_ALLOWED`）／`incomplete`（`RELEASE_BLOCKED`）／`conflict`（`RELEASE_BLOCKED`，可与缺报并存）／`pending_verification`（`UNVERIFIED`）／`job_not_found`（HTTP 404）。
- 每个索引给出 `state`：`ok` / `missing_result` / `missing_reports` / `conflict` / `missing_reports_and_conflict`，以及该索引的 Pod 明细、成功数、已报数、统一 digest、digest 分组。
- 报告匹配是严格五元组：`namespace + job_name + job_uid == Job.uid + pod_uid == 集群 Pod.uid + index == Pod 完成索引注解`；任何一项不符都不计入，并在 `unmatched_reports` 给出机器可读原因。
- 重复上报按 `(namespace, job_uid, pod_uid)` upsert 最新摘要，同时事件表保留全部历史（演示中同一重试 Pod 修正摘要后 `event_count=2` 且可查 `/api/v1/report-events`）。

## 3. 自测与实测结果（均在本工作区真实执行）

### 3.1 环境

- 沙箱：Debian 12 (bookworm)，Linux 7.0，Python 3.11.2；**无 docker / docker compose / kubectl / kind / podman**，且无 root/sudo。
- 网络可访问 PyPI；系统 Python 无 pip/ensurepip 且启用 PEP 668，故通过 get-pip 将 pip 与 `fastapi==0.115.6 / uvicorn==0.34.0 / httpx==0.28.1 / pytest==8.3.4 / pyyaml==6.0.2` 安装到 `/tmp/pylibs`（仅用于本机自测，不污染仓库；容器镜像按 `requirements.txt` 正常安装）。

### 3.2 自动化测试

```
$ PYTHONPATH=/tmp/pylibs python3 -m pytest tests/ -q
29 passed, 1 warning in 0.69s
```

覆盖：三索引全齐一致；Job Complete 但索引 2 仅 Failed；成功 Pod 缺报；同索引两成功 Pod 摘要冲突/一致；Failed 重试 Pod 不计入；未知 Pod UID；他 Job 归属；上报 job_uid 不符；索引注解不符；alpha 旧注解；超预期索引；NonIndexed 告警；失联→pending；Job 404；SQLite upsert/事件/过滤/重置/跨连接持久化；FastAPI 上报/核对/422/失联/404/重置；以及直接用 `mock_k8s.seeds` 三个场景数据的集成核对。

所有 Python 文件 `py_compile` 通过；两个 shell 脚本 `bash -n` 通过。

### 3.3 端到端实测（以与 Compose 完全相同的 uvicorn 模块命令直跑两个进程）

- 样例端：`PYTHONPATH=/tmp/pylibs python3 -m uvicorn mock_k8s.server:app --host 127.0.0.1 --port 8080` → `/healthz` 200，`/_mock/state` 返回 3 个 Job / 10 个 Pod。
- 核对服务：`DB_PATH=/workspace/data/dev.db K8S_API_BASE=http://127.0.0.1:8080 python3 -m uvicorn app.main:app --host 127.0.0.1 --port 8000` → `/healthz` 200，`/openapi.json` 生成 8 组路径。
- 带断言演示：`python3 scripts/demo.py`（最终代码、全新 DB）→ **退出码 0，合计 67 项断言全部通过**（日志 `/tmp/demo-final.log`）。关键实测序列：
  1. **迟报补齐**：报索引 0/1 后核对 `incomplete / RELEASE_BLOCKED`，`missing_report_pods=[{index:2,pod_uid:…003,pod_name:shard-late-2}]`，`missing_result_indices=[]`；补报索引 2 后 `complete_consistent / RELEASE_ALLOWED`，三索引 digest 与上报一致。
  2. **同索引重试冲突**：`shard-retry` 索引 0 的 `shard-retry-0-a`/`-b` 两个 Succeeded Pod 报不同 digest → `conflict`，`conflicting_pods` 恰好为这两个 UID，`summary_conflicts[0].digest_groups` 为 2 组；同索引 Failed 尝试 Pod 未被计入、不产生缺报；b 以同一 UID 重报与 a 一致的 digest 后转为 `complete_consistent`，事件历史 `count=2`。
  3. **断连恢复**：`POST /_mock/outage {"outage":true}` 后核对返回 `pending_verification / UNVERIFIED`，`control_plane.reachable=false, error_type=http_503`；失联期间 POST 索引 1/2 均 201，暂存计数到 3；`outage:false` 后核对 `complete_consistent`，`counts.staged_reports_scanned=3`、`control_plane.reachable=true`。
  4. **附加严格性**：`shard-gap` Job 状态 Complete 但索引 2 Pod Failed → `missing_result_indices=[2]`；伪造不存在 UID 的上报进入 `unmatched_reports(reason=pod_uid_not_found)`，不能凑齐索引。
- curl 人工脚本：`bash scripts/demo_curl.sh` 最终代码下退出码 0；响应状态计数为 `complete_consistent×3、conflict×1、incomplete×1、pending_verification×1`，门禁 `RELEASE_ALLOWED×3 / RELEASE_BLOCKED×2 / UNVERIFIED×1`。
- **连接拒绝型失联**补充验证：另起 API 实例于 :8001 且 `K8S_API_BASE=http://127.0.0.1:9999`（无监听），失联中上报 201（event=1），核对返回 `pending_verification`，`error_type=connect`，错误为 `[Errno 111] Connection refused`，`staged_report_count=1`。
- Compose 交付件校验：`docker-compose.yml` 通过 PyYAML 解析与关键语义断言（三服务；api `depends_on.k8s-sample.condition=service_healthy`；`K8S_API_BASE=http://k8s-sample:8080`；mock command 指向 `mock_k8s.server:app:8080`；demo command 为 `python scripts/demo.py` 且 profile=`demo`；命名卷 `shard-verify-data`）。曾尝试下载 Compose v2 独立二进制做 `docker compose config`，沙箱到 GitHub 下载极慢（9 分钟约 17MB/约 65MB），已中止清理；该项以 YAML/语义校验 + 与 compose 等价的直跑实测替代。

### 3.4 自测中真实发现并修复的问题

1. SQLite 中 `idx AS index` 把保留字 `INDEX` 作别名导致 `OperationalError: near "index"`（11 个用例报错）→ 改为 `idx AS "index"`，29 用例全绿。
2. Mock 路由返回注解 `JSONResponse | dict[str, Any]` 被 FastAPI 当作响应模型字段而启动失败（`Invalid args for response field`）→ 移除联合返回注解（返回 `JSONResponse` 时 FastAPI 原样透传），样例端正常启动。
3. 核对函数初版用 `event_id` 标记“已消费报告”，但暂存当前态视图不含 event_id，且残留无效标记 → 改为按报告对象 `id()` 跟踪匹配消费，重跑全部测试与演示通过。
4. 待核实响应初版缺少正常结果的集合字段（客户端需处理 null）→ 补齐同形状空集合与 `counts`。

## 4. 待完成事项 / 局限（如实说明）

1. **未在本机执行 `docker compose up --build`**：该沙箱没有 Docker 守护进程也无容器运行时，无法构建镜像/起 Compose。已用完全相同的 uvicorn 启动命令对同一镜像内代码路径做了端到端实测；请在有 Docker 的环境执行：
   ```bash
   docker compose up --build -d
   docker compose --profile demo run --rm demo   # 期望：67 项断言全部通过
   # 进程级断连：docker compose stop k8s-sample → 核对 pending；docker compose start k8s-sample → 恢复
   ```
   若构建环境拉取 `python:3.11-slim` 或 PyPI 受限，可配置镜像源；`requirements.txt` 版本即本机实测版本。
2. **未对接真实 Kubernetes 集群**：当前 K8s 读取针对样例端验证；客户端已按标准 API 路径实现并支持 ServiceAccount token/CA（`K8S_API_BASE=https://kubernetes.default.svc`，自动读 `/var/run/secrets/kubernetes.io/serviceaccount/{token,ca.crt}`），但真实集群的 RBAC、分页（Pod 量大时应改用 field/分页或 informer）、TLS 与版本差异尚未联调。README 已给 Role/RoleBinding 与 Downward API 示例。
3. **生产化加固未做**：上报端点目前无鉴权/签名（样例定位，CORS 全开、admin reset 默认开启且端口仅绑回环）；SQLite 适合单机/演示，多副本应换 PostgreSQL；缺少 Prometheus 指标、webhook/流水线门禁集成、告警与审计导出；摘要只做一致性比对，未校验 digest 与实际产物（需对象存储/校验回调）。
4. **演示数据为合成样例**：`retry` 场景刻意构造“同索引两个都 Succeeded 的 Pod”以覆盖需求明确要求的冲突判定（真实控制器中同索引重复成功属罕见/至少一次语义场景）；`gap` 场景刻意让 Job 状态与 Pod 实况不一致，用于证明门禁不盲信 Job Complete。
5. 改动目前全部在工作区未提交（仓库仅有初始 archive 提交）；如需我可以按规范创建分支并提交（含 Co-Authored-By 署名）。

## 5. 复现实验的最短路径

```bash
# 自动化测试（需先 pip install -r requirements-dev.txt）
pytest -q

# 一键演示（Docker 路径）
docker compose up --build -d
docker compose --profile demo run --rm demo

# 无 Docker 路径
pip install -r requirements.txt
bash scripts/run_local.sh        # 两个服务就绪后另开终端：
python3 scripts/demo.py
bash scripts/demo_curl.sh
```

服务地址：API `http://127.0.0.1:8000`（Swagger `/docs`），样例 K8s `http://127.0.0.1:8080`（状态 `/_mock/state`）。

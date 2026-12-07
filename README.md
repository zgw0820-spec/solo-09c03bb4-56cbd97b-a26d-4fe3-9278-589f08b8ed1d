# Shard Gate —— Kubernetes Indexed Job 分片结果放行核对 + 紧急并行名额交接服务

制品放行前，发布工程师用本服务核对 **Kubernetes Indexed Job** 的分片检查结果：

- Pod 完成分片后，通过 FastAPI 上报摘要（如分片产物的 `sha256`），服务先落 SQLite 暂存；
- 核对时实时调用 Kubernetes API，读取 Job 的预期索引（`0..spec.completions-1`）与 Pod 状态；
- **只计**同时满足「上报 Pod UID == 集群 Pod UID」「Pod 归属该 Job（ownerReference / controller-uid + Job UID）」「完成索引注解与索引相符」且 `phase=Succeeded`（容器退出码均为 0）的 Pod；
- 即使 Job 已标记 `Complete`，**每个预期索引仍必须有成功 Pod**；
- 同一索引下的**所有**成功 Pod 必须全部报齐，且摘要 digest **全部一致**，该索引才算齐且一致；
- 响应明确列出：`missing_result_indices`（缺结果的索引）、`missing_report_pods`（缺报的成功 Pod）、`conflicting_pods` / `summary_conflicts`（摘要冲突的 Pod 与分组）；
- Kubernetes 控制面失联时，核对返回 `pending_verification`（待核实，门禁 `UNVERIFIED`），**上报接口照常接收并暂存**；控制面恢复后重新核对即可。

紧急发版时，值班员还可用本服务的**并行名额交接 API**（`/api/v1/handovers`）把低优先级源 Indexed Job 的 `parallelism` 分批调拨给制品检查目标 Job：操作号幂等、双方 UID 前置条件、Job 级互斥锁、占用数按 `max(当前上限, 未结束 Pod 数)`（退出中 Pod 也算）、源至少留 1 个名额、写入回包超时标待确认、重启后同号同参续办且已转名额只计一次、同号换参数拒绝、任一 Job 消失/换 UID/结束即停止。详见下文「并行名额交接」。

仓库同时附带一个**本地 Kubernetes 样例端**（`mock_k8s/`，实现同构的 batch/v1 Job 与 v1 Pod 只读 + Job PATCH 接口 + 四个演示场景与故障/控制接口），用 Docker Compose 一键拉起，无需真实集群。

## 目录结构

```
app/                  FastAPI 核对 + 交接服务
  main.py             路由与应用工厂（核对路由 + /api/v1/handovers* 交接路由）
  models.py           请求模型（Pydantic v2：上报、核对、交接创建/推进）
  db.py               SQLite 暂存（reports 当前态 upsert + report_events 事件留痕）
  handover_store.py   交接持久化（handovers / handover_steps / handover_events / job 锁）
  handover_rules.py   交接纯规则（占用数 max(上限, 未结束 Pod)、退出中判定、运行态/Indexed 守卫）
  handover_service.py 交接状态机（幂等创建/续办、分批、UID 前置、超时待确认对账、停止）
  k8s_client.py       Kubernetes API 客户端（读 + 带 UID/RV 前置的 Job PATCH；超时/失败分类）
  reconcile.py        纯函数核对规则（可独立单测）
  service.py          核对编排：取数 + 暂存 + 核对 + 失联降级
  config.py           环境变量配置（含 SA token/CA 自动发现、读/写超时）
mock_k8s/             本地 Kubernetes 样例端
  server.py           模拟 K8s API 路由（含 Job PATCH 前置条件）+ /_mock 演示控制
  seeds.py            late / retry / gap / handover 四个场景的 K8s 风格种子对象
scripts/
  demo.py             核对端到端演示 + 67 项断言（仅标准库，可在容器内运行）
  demo_handover.py    交接端到端演示 + 59 项断言（延迟退出 / 超时待确认 / 续办 / 锁 / UID 停止）
  demo_curl.sh        核对流程纯 curl 人工请求演示
  demo_handover_curl.sh  交接流程纯 curl 人工请求演示
  run_local.sh        无 Docker 时本地同时启动两个服务
tests/                pytest 用例（49 项：规则/存储/API/种子集成 + 交接 20 项）
Dockerfile            同一镜像承载 api 与 k8s-sample（command 区分）
docker-compose.yml    k8s-sample + shard-verify-api + 可选 demo / demo-handover 一次性容器
requirements.txt
```

## 快速开始（Docker Compose，推荐）

```bash
# 构建并启动：样例 K8s 端 :8080，核对服务 :8000（均只绑定 127.0.0.1）
docker compose up --build -d

# 查看状态/日志
docker compose ps
docker compose logs -f shard-verify-api

# 方式 A：在一次性 demo 容器里跑带断言的完整演示（三个核对场景）
docker compose --profile demo run --rm demo

# 方式 A2：跑并行名额交接演示（59 项断言：延迟退出占用 / 目标提额回包超时 /
#          待确认对账 / 重启式同号续办 / Job 锁 / 换 UID 停止）
docker compose --profile handover-demo run --rm demo-handover

# 方式 B：在宿主机跑演示脚本（需 Python 3.10+，仅标准库；先启动两个服务）
python3 scripts/demo.py                 # 核对三场景，67 项断言
python3 scripts/demo_handover.py        # 交接全流程，59 项断言
bash scripts/demo_handover_curl.sh      # 交接流程的逐条 curl 对照
```

打开交互式 API 文档：<http://127.0.0.1:8000/docs>；样例端状态：<http://127.0.0.1:8080/_mock/state>。

### 断连恢复的两种演示

- **API 级模拟失联**（`scripts/demo.py` 场景 3 自动完成）：样例端 `POST /_mock/outage {"outage": true}` 后 K8s 数据接口返回 503，核对得到 `pending_verification`；失联期间上报仍被接收；`{"outage": false}` 恢复。
- **进程级断连**（真实 Compose 操作）：

  ```bash
  docker compose stop k8s-sample     # 核对 -> pending_verification（连接被拒），POST /reports 仍 201
  docker compose start k8s-sample    # 恢复后重新核对 -> complete_consistent
  ```

## 无 Docker 本地运行

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
bash scripts/run_local.sh            # 后台拉起 :8080 样例端与 :8000 服务，日志在 logs/
                                     # （已导出 K8S_WRITE_TIMEOUT_SECONDS=3，便于交接超时演示）
# 另开终端：
python3 scripts/demo.py               # 核对三场景 67 项断言
python3 scripts/demo_handover.py     # 交接全流程 59 项断言
bash scripts/demo_curl.sh            # 可选：核对流程逐条 curl 对照
bash scripts/demo_handover_curl.sh   # 可选：交接流程逐条 curl 对照
```

> 本仓库自测环境（Debian 12 沙箱）没有 Docker 守护进程，因此是用与 Compose 完全相同的
> uvicorn 模块命令在本机直接启动两个进程完成的端到端实测；详见 `DELIVERY.md`。

## API 一览

### 1) Pod 上报摘要（接收即暂存）

`POST /api/v1/reports` → `201`

```json
{
  "namespace": "release-demo",
  "job_name": "shard-late",
  "job_uid": "00000000-1111-4111-8111-111111111101",
  "pod_name": "shard-late-2",
  "pod_uid": "11111111-0000-4000-8000-000000000003",
  "index": 2,
  "summary_digest": "sha256:9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08",
  "summary": {"rows": 2048, "artifact": "s3://bucket/shards/2.bin"},
  "reported_at": "2026-12-07T01:08:00Z",
  "source": "shard-worker"
}
```

- 同一 `(namespace, job_uid, pod_uid)` 重复上报：当前摘要 upsert 为最新值，`report_events` 追加留痕（`GET /api/v1/report-events?pod_uid=...` 可查历史）。这对应重试后同一 Pod 修正摘要的场景。
- 字段校验失败返回 `422`；**任何时候（包括控制面失联）上报都不依赖 K8s 可达性**。

### 2) 执行核对

`GET /api/v1/jobs/{namespace}/{job_name}/verification`（或 `POST /api/v1/verify`，body `{"namespace","job_name"}`）

业务结论在 HTTP 200 的 body 中表达：

| `verification_status` | `gate_decision` | 含义 |
|---|---|---|
| `complete_consistent` | `RELEASE_ALLOWED` | 每个预期索引都有相符的成功 Pod，全部报齐且摘要一致 |
| `incomplete` | `RELEASE_BLOCKED` | 有索引缺成功 Pod（`missing_result_indices`）和/或成功 Pod 缺报（`missing_report_pods`） |
| `conflict` | `RELEASE_BLOCKED` | 存在同索引多成功 Pod 摘要不一致（`summary_conflicts` / `conflicting_pods`），可能同时缺报 |
| `pending_verification` | `UNVERIFIED` | 控制面失联/超时/5xx，无法实时核对；摘要仍在暂存，恢复后重查 |
| `job_not_found`（HTTP 404） | `UNVERIFIED` | Kubernetes 中找不到该 Job |

正常响应节选（迟报阶段）：

```json
{
  "verification_status": "incomplete",
  "gate_decision": "RELEASE_BLOCKED",
  "message": "分片结果不齐：1 个成功 Pod 缺报摘要。",
  "expected_indices": [0, 1, 2],
  "missing_result_indices": [],
  "missing_report_pods": [
    {"index": 2, "pod_uid": "11111111-...-003", "pod_name": "shard-late-2",
     "reason": "no_staged_report",
     "message": "该成功 Pod 没有匹配 UID/Job 归属/索引的上报摘要"}
  ],
  "indices": [
    {"index": 0, "state": "ok", "successful_pod_count": 1, "reported_pod_count": 1,
     "summary_digest": "sha256:1502..."},
    {"index": 2, "state": "missing_reports", "successful_pod_count": 1, "reported_pod_count": 0}
  ],
  "counts": {"expected_indices": 3, "ok_indices": 2, "missing_report_pods": 1}
}
```

冲突响应节选（同索引两个成功 Pod、两个 digest 分组）：

```json
{
  "verification_status": "conflict",
  "gate_decision": "RELEASE_BLOCKED",
  "summary_conflicts": [
    {"index": 0, "digest_groups": [
      {"digest": "sha256:2c17...", "pods": [{"pod_name": "shard-retry-0-a", "pod_uid": "...a1"}]},
      {"digest": "sha256:d64e...", "pods": [{"pod_name": "shard-retry-0-b", "pod_uid": "...b1"}]}
    ]}
  ],
  "conflicting_pods": [
    {"index": 0, "pod_name": "shard-retry-0-a", "reported_digest": "sha256:2c17..."},
    {"index": 0, "pod_name": "shard-retry-0-b", "reported_digest": "sha256:d64e..."}
  ]
}
```

待核实响应：

```json
{
  "verification_status": "pending_verification",
  "gate_decision": "UNVERIFIED",
  "pending": true,
  "message": "控制面失联，无法获取 Kubernetes Job/Pod 状态，本次结果为待核实；Pod 摘要仍可正常接收并暂存，控制面恢复后重新调用核对即可。",
  "control_plane": {"reachable": false, "error_type": "http_503", "error": "Kubernetes API 返回 503: ..."},
  "staged_report_count": 3
}
```

### 3) 其他端点

- `GET /healthz` — 存活探针；`GET /api/v1/meta` — 规则与配置元数据；
- `GET /api/v1/reports?namespace=&job_name=&pod_uid=` — 查看暂存当前态；
- `GET /api/v1/report-events?pod_uid=` — 上报事件历史；
- `GET /api/v1/jobs/{ns}/{name}/reports` — 某 Job 的暂存摘要；
- `POST /api/v1/admin/reports/reset?namespace=&job_name=` — 清空暂存（演示/测试；`ADMIN_RESET_ENABLED=0` 关闭）。

### 4) 并行名额交接（紧急发版：低优先级 Job → 制品检查 Job）

值班员从低优先级源 Indexed Job 调拨 `parallelism` 名额给制品检查目标 Indexed Job。
交接是**可分批、可恢复、幂等**的状态机，全部状态落 SQLite（`handovers / handover_steps /
handover_events / handover_job_locks`），重启后凭操作号续办。

#### 4.1 创建 / 续办：`POST /api/v1/handovers`（别名 `POST /api/v1/handover`）

```json
{
  "operation_id": "HO-RELEASE-20261207-001",
  "amount": 4,
  "batch_size": 1,
  "source": {
    "namespace": "release-demo",
    "name": "low-priority-build",
    "uid": "44444444-aaaa-4444-8444-444444444404"
  },
  "target": {
    "namespace": "release-demo",
    "name": "artifact-check",
    "uid": "55555555-bbbb-4555-8555-555555555505"
  }
}
```

- `operation_id`：幂等操作号（`^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`）。**同号 + 同参数**重复提交 = 续办（先对账未决批次，再推进一批）；**同号换参数**（`amount` 或任一 ns/name/UID 不同）返回 `409 operation_id_param_mismatch`。
- `amount`：申请调拨名额数（也接受 `quota` / `slots_requested` / `count` 别名；源/目标也可用扁平字段 `source_namespace/source_name/source_uid`、`target_*`）。
- `batch_size`：每批名额；省略时创建即一次转完全部 `amount`。之后可用 advance 逐批推进。
- 创建时实时预检：两个 Job 都存在、集群 UID 与提交 UID 一致、都在运行（无 Complete/Failed 终态条件、`spec.suspend != true`）、均为 Indexed；`amount <= 源当前 parallelism - 1`（源**至少留 1 个名额**），否则 `400 amount_exceeds_releasable`（响应带 `max_releasable`）。
- 每个 Job（按 `namespace/name`）同一时间只能参加一笔活动交接（源或目标均可），冲突返回 `409 job_already_in_handover`（带 `locked_by`）。交接完成/停止后锁释放。
- 创建成功后立即执行首批；正常业务结论在 HTTP 200 的 `status` 中表达。

#### 4.2 推进 / 对账：`POST /api/v1/handovers/{operation_id}/advance`

（别名 `/resume`、`/confirm`、以及 `POST /api/v1/handovers/{operation_id}`；单数前缀
`/api/v1/handover/{id}/advance|resume` 同样可用。）请求体可选 `{"slots": 1}`（或
`{"batch_size": 1}`）；省略时用交接单默认 `batch_size`，再省略则转完剩余。

每批的执行与安全规则：

1. 实时重读两个 Job/Pod 并复核 UID 与运行态；计算源占用
   `occupied_slots = max(spec.parallelism, 未结束 Pod 数)`，其中带 `deletionTimestamp`
   且尚未进入 Succeeded/Failed 的**退出中 Pod 同样计入**（响应 `source.occupancy` 给出
   `parallelism_cap / non_terminated_pod_count / terminating_pod_count / occupied_slots`）。
2. 先把**源** `parallelism` 绝对值写到 `原上限 - 累计已转 - 本批`（恒 ≥ 1），再把**目标**
   写到 `原上限 + 累计已转`；目标累计接收不会超过源从原上限腾出的名额（`transferred <= amount`）。
3. 写入是带前置条件的 `PATCH .../jobs/{name}`（merge-patch 体携带 `metadata.uid` 与
   `metadata.resourceVersion`；样例端强制校验，不符返回 409 `UIDPreconditionFailed` /
   `ResourceVersionConflict`）。写入前的实时 GET 复核是第一道 UID 前置。
4. 若任一 Job **消失（404）/ 换 UID / 结束或挂起**，交接立即落 `status=stopped`
   （`stop_reason` 如 `source_uid_changed` / `target_job_gone` / `source_job_finished`），
   释放 Job 锁，之后再推进只返回 stopped、不再写入。
5. 写入**回包超时 / 传输失败 / 5xx** 不假定成败：该批次落 `uncertain`、交接单落
   `status=awaiting_confirmation`（HTTP 仍 200，`confirmation_pending=true`，`transferred`
   不增加），响应步骤的对应腿给出 `error_type=write_timeout`。下次 advance（或重启后同号
   同参 POST）先读集群对账：若写入已落地则按观测值确认（`via=observed_reconcile`，不重复
   PATCH），否则用新 resourceVersion 重试；批次在单事务内置 `committed` 并
   `transferred += slots`，**重复/并发续办不会二次计数**。

#### 4.3 查询：`GET /api/v1/handovers/{operation_id}` / `GET /api/v1/handovers`

响应关键字段（节选）：

```json
{
  "operation_id": "HO-RELEASE-20261207-001",
  "status": "in_progress",
  "confirmation_pending": false,
  "amount": 4,
  "transferred": 2,
  "pending": 2,
  "source": {
    "namespace": "release-demo", "name": "low-priority-build",
    "uid": "44444444-...", "parallelism": 4, "original_parallelism": 6,
    "occupancy": {"parallelism_cap": 4, "non_terminated_pod_count": 5,
                  "terminating_pod_count": 2, "occupied_slots": 5}
  },
  "target": {"name": "artifact-check", "parallelism": 4, "original_parallelism": 2, "occupancy": {}},
  "steps": [
    {"seq": 1, "slots": 1, "status": "committed",
     "source_leg": {"state": "applied", "parallelism": 5, "via": "write"},
     "target_leg": {"state": "applied", "parallelism": 3, "via": "write"}},
    {"seq": 2, "slots": 1, "status": "committed",
     "source_leg": {"state": "applied", "parallelism": 4},
     "target_leg": {"state": "applied", "parallelism": 4, "via": "observed_reconcile"}}
  ],
  "events": [{"kind": "created"}, {"kind": "batch_committed"}, {"kind": "write_uncertain"},
             {"kind": "batch_confirmed"}],
  "message": "交接进行中：已转 2/4，待转 2（可分批推进）。"
}
```

`status` 取值：`in_progress` / `awaiting_confirmation`（有待确认写入）/ `completed`
（`transferred == amount`，锁释放）/ `stopped`（硬性前置破坏，带 `stop_reason` 与
`stop_detail`）。管理端点 `POST /api/v1/admin/handovers/reset` 清空全部交接数据（受
`ADMIN_RESET_ENABLED` 控制）。

> 期间 `parallelism` 的变更只由本交接接口发出：服务内没有其他 Job 写端点；交接写入使用
> 绝对目标值 + UID/RV 前置，即使遇到外部漂移，续办对账也会把两端收敛到交接计划值。

#### 4.4 规定演示的实测序列（`scripts/demo_handover.py`，59 项断言全过）

样例场景 `handover`：源 `release-demo/low-priority-build`（UID `44444444-…-404`，
parallelism=6，5 个 Running Pod + 2 个 Succeeded），目标 `release-demo/artifact-check`
（UID `55555555-…-505`，parallelism=2，2 个 Running Pod），两边均在运行。

1. 调 `/_mock/pods/.../terminate` 把源的 `low-build-3/4` 置为退出中（phase 仍 Running、
   带 deletionTimestamp）；
2. 创建 `HO-DEMO-001`，`amount=4, batch_size=1` → 首批 6→5 / 2→3，响应
   `transferred=1 pending=3`，占用快照 `occupied=max(5,5)=5`（退出中 2 个计入）；
3. `POST /_mock/faults/patch-delay` 让**目标**下一次 PATCH 在应用后延迟 8s 回包
   （API `K8S_WRITE_TIMEOUT_SECONDS=3`）；推进第二批：源 5→4 成功，目标 3→4 的回包在
   3.0s 超时 → 响应 `awaiting_confirmation`、步骤 `uncertain/write_timeout`、`transferred`
   仍为 1；此时查样例状态可见目标 parallelism 实际已是 4（写入生效、仅回包超时）；
4. 再次 advance：对账读到目标已为 4 → 双腿 `observed_reconcile` 确认，批次只计数一次
   （`transferred=2`），未多发 PATCH；
5. 第三批时两个退出中 Pod 仍未结束：源降到 3，占用 `max(3,5)=5` 被如实列出；
   调 `/finish` 让两个 Pod 结束后，未结束 Pod 降为 3；
6. 第四批完成：源最终 **6→2**（申请降 4、保底 1 未破），目标 **2→6**，
   `transferred=4 pending=0 status=completed`，占用回落 `max(2,3)=3`；
7. 同号同参重放 → 仍 completed、计数与集群值不变；同号改 `amount=3` → 409
   `operation_id_param_mismatch`；
8. 第二幕：活动交接持有锁时另一操作号抢同一源 Job → 409 `job_already_in_handover`；
   `/_mock/jobs/.../swap-uid` 模拟源 Job 同名重建换 UID → advance 得
   `stopped/source_uid_changed`（明细含 expected/actual UID），锁释放；用新 UID 建新交接
   成功完成。

另外在本机用**真实重启 API 进程 + 同一 SQLite 文件**验证过：超时待确认单
`HO-RS-UNC` 在 API 被杀掉重启后仍为 `awaiting_confirmation/transferred=0`，同号同参
POST 续办后对账确认首批（双腿 observed），再 advance 完成第二批，最终集群 4/4、锁为 0。

### 样例端控制接口（仅 `mock_k8s`）

- `POST /_mock/reset?scenario=all|late|retry|gap|handover` — 重建场景数据、清除模拟失联/故障/定时器；
- `POST /_mock/outage` body `{"outage": true|false}` — 开关 K8s 数据接口 503；
- `GET /_mock/state` — 查看当前 Job/Pod 清单与 UID/索引/相位/parallelism/terminating；
- `POST /_mock/faults/patch-delay` body `{"namespace","name","delay_seconds","once":true}` —
  指定 Job 的下一次 PATCH 应用后延迟回包（交接超时演示）；
- `POST /_mock/jobs/{ns}/{name}/swap-uid` — 模拟 Job 删除同名重建（UID 变化，同步 Pod 归属）；
- `POST /_mock/jobs/{ns}/{name}/delete` — 模拟 Job 消失；
- `POST /_mock/pods/{ns}/{name}/terminate` body `{"delay_seconds": 0}` — 置 Pod 退出中
  （可选延迟自动结束）；`POST /_mock/pods/{ns}/{name}/finish` — 立即结束。

## 三个演示场景（脚本自动断言）

| 场景 | 样例 Job | 过程 | 预期结论 |
|---|---|---|---|
| 迟报补齐 | `release-demo/shard-late`（completions=3，Job 已 Complete，3 Pod 均 Succeeded） | 先报索引 0/1 → 核对；再补报索引 2 → 核对 | 首次 `incomplete`，`missing_report_pods=[shard-late-2]`；补齐后 `complete_consistent` |
| 同索引重试冲突 | `release-demo/shard-retry`（completions=2；索引 0 有 Failed 尝试 + 两个 Succeeded Pod a/b） | a/b 报不同 digest，索引 1 正常 → 核对；b 以同 UID 重报与 a 一致的 digest → 再核对 | 首次 `conflict`，列出 a/b 与两个摘要分组；修正后 `complete_consistent`，事件历史 2 条 |
| 断连恢复 | `release-demo/shard-late` | 样例端 outage → 核对；失联中报索引 1/2；恢复 → 核对 | 失联时 `pending_verification/UNVERIFIED` 且上报 201；恢复后 `complete_consistent`，3 条暂存全部参与 |
| 名额交接 | `release-demo/low-priority-build`（源，parallelism=6，含 2 个延迟退出 Pod）→ `release-demo/artifact-check`（目标，parallelism=2） | 4 名额分 4 批；中途注入目标提额回包 8s 延迟（API 写超时 3s）；Pod 延迟退出后结束；换 UID 触发停止 | 59 项断言全过：`transferred/pending` 逐批正确；超时→`awaiting_confirmation`→对账只计一次；占用 `max(上限,未结束Pod)` 含退出中；同号换参 409；锁冲突 409；换 UID → `stopped` |

附加规则检查：`release-demo/shard-gap` 的 Job 状态为 Complete 但索引 2 的 Pod 为 Failed —— 仍报 `missing_result_indices=[2]`；伪造不存在的 `pod_uid` 上报归入 `unmatched_reports[].reason=pod_uid_not_found`，不能凑齐索引。

运行自测：

```bash
pip install -r requirements-dev.txt
pytest -q
# 49 passed：核对规则边界 / SQLite 暂存 / FastAPI 接口与失联降级 / 种子场景集成（29）
#          + 交接纯规则 / 状态机 / 幂等重启 / 超时对账 / 锁 / 停止条件 / 路由 / mock PATCH（20）
```

## 对接真实 Kubernetes 集群

服务不依赖 mock 专用协议，`app/k8s_client.py` 调用的是标准 K8s API 路径。部署到集群时：

- 设置 `K8S_API_BASE`（集群内通常为 `https://kubernetes.default.svc`）；
- 自动读取 `/var/run/secrets/kubernetes.io/serviceaccount/token` 与 `ca.crt`（也可用 `K8S_BEARER_TOKEN` / `K8S_TOKEN_FILE` / `K8S_CA_FILE` 覆盖）；
- 为服务 Account 授予目标命名空间的 `batch/jobs` get/list/patch/update 与 `pods` list 权限
（核对只需只读；名额交接需要 PATCH `spec.parallelism`，并依赖 UID/resourceVersion 前置）：

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  namespace: release-demo
  name: shard-verify-reader
rules:
  - apiGroups: ["batch"]
    resources: ["jobs"]
    verbs: ["get", "list", "patch", "update"]
  - apiGroups: [""]
    resources: ["pods"]
    verbs: ["list", "get"]
```

> 交接写入当前以 merge-patch 携带 `metadata.uid` + `metadata.resourceVersion` 前置；
> 对接真实集群时建议改用「GET 全量对象 → 修改 `spec.parallelism` → PUT 带回
> resourceVersion」的标准乐观并发写（或 JSON Patch 的 `test /metadata/uid` 前置），
> 服务层的写入前 UID 复核与超时对账逻辑不变。

Pod 侧建议通过 Downward API 注入索引与 Job 身份，例如：

```yaml
env:
  - name: JOB_COMPLETION_INDEX
    valueFrom:
      fieldRef:
        fieldPath: metadata.annotations['batch.kubernetes.io/job-completion-index']
  - name: JOB_UID
    valueFrom:
      fieldRef:
        fieldPath: metadata.labels['controller-uid']
```

生产化建议（当前为样例交付的待办）：上报/交接端点鉴权（ServiceAccount token / mTLS）、摘要签名与防重放、交接操作的审批与审计导出（当前已有 `handover_events` 全量留痕）、SQLite 换 PostgreSQL（多副本下需要分布式锁/乐观并发）、核对结果 webhook 与发布流水线门禁集成、Prometheus 指标（交接批次/待确认数/停止原因）、多副本与分页拉取 Pod；交接写真实集群时把 PATCH 前置换成标准 resourceVersion PUT / JSON-Patch `test` UID，并在真实 Job 控制器上验证降限后运行中 Pod 的 draining 行为（本样例的占用口径 `max(parallelism, 未结束 Pod)` 已按“退出中也算”实现并断言）。

# Shard Gate —— Kubernetes Indexed Job 分片结果放行核对服务

制品放行前，发布工程师用本服务核对 **Kubernetes Indexed Job** 的分片检查结果：

- Pod 完成分片后，通过 FastAPI 上报摘要（如分片产物的 `sha256`），服务先落 SQLite 暂存；
- 核对时实时调用 Kubernetes API，读取 Job 的预期索引（`0..spec.completions-1`）与 Pod 状态；
- **只计**同时满足「上报 Pod UID == 集群 Pod UID」「Pod 归属该 Job（ownerReference / controller-uid + Job UID）」「完成索引注解与索引相符」且 `phase=Succeeded`（容器退出码均为 0）的 Pod；
- 即使 Job 已标记 `Complete`，**每个预期索引仍必须有成功 Pod**；
- 同一索引下的**所有**成功 Pod 必须全部报齐，且摘要 digest **全部一致**，该索引才算齐且一致；
- 响应明确列出：`missing_result_indices`（缺结果的索引）、`missing_report_pods`（缺报的成功 Pod）、`conflicting_pods` / `summary_conflicts`（摘要冲突的 Pod 与分组）；
- Kubernetes 控制面失联时，核对返回 `pending_verification`（待核实，门禁 `UNVERIFIED`），**上报接口照常接收并暂存**；控制面恢复后重新核对即可。

仓库同时附带一个**本地 Kubernetes 样例端**（`mock_k8s/`，实现同构的 batch/v1 Job 与 v1 Pod 只读接口 + 三个演示场景），用 Docker Compose 一键拉起，无需真实集群。

## 目录结构

```
app/                  FastAPI 核对服务
  main.py             路由与应用工厂
  models.py           上报请求模型（Pydantic v2）
  db.py               SQLite 暂存（reports 当前态 upsert + report_events 事件留痕）
  k8s_client.py       Kubernetes API 客户端（超时/连接失败/5xx -> ControlPlaneUnavailable）
  reconcile.py        纯函数核对规则（可独立单测）
  service.py          编排：取数 + 暂存 + 核对 + 失联降级
  config.py           环境变量配置（含 SA token/CA 自动发现）
mock_k8s/             本地 Kubernetes 样例端
  server.py           模拟 K8s API 路由 + /_mock 演示控制（重置场景、模拟失联）
  seeds.py            late / retry / gap 三个场景的 K8s 风格种子对象
scripts/
  demo.py             端到端演示 + 67 项断言（仅标准库，可在容器内运行）
  demo_curl.sh        纯 curl 人工请求演示
  run_local.sh        无 Docker 时本地同时启动两个服务
tests/                pytest 用例（29 项：规则单测 / 存储 / API / 种子场景集成）
Dockerfile            同一镜像承载 api 与 k8s-sample（command 区分）
docker-compose.yml    k8s-sample + shard-verify-api + 可选 demo 一次性容器
requirements.txt
```

## 快速开始（Docker Compose，推荐）

```bash
# 构建并启动：样例 K8s 端 :8080，核对服务 :8000（均只绑定 127.0.0.1）
docker compose up --build -d

# 查看状态/日志
docker compose ps
docker compose logs -f shard-verify-api

# 方式 A：在一次性 demo 容器里跑带断言的完整演示（三个场景）
docker compose --profile demo run --rm demo

# 方式 B：在宿主机跑演示脚本（需 Python 3.10+，仅标准库）
python3 scripts/demo.py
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
# 另开终端：
python3 scripts/demo.py
bash scripts/demo_curl.sh            # 可选：逐条 curl 对照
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

### 样例端控制接口（仅 `mock_k8s`）

- `POST /_mock/reset?scenario=all|late|retry|gap` — 重建场景数据并清除模拟失联；
- `POST /_mock/outage` body `{"outage": true|false}` — 开关 K8s 数据接口 503；
- `GET /_mock/state` — 查看当前 Job/Pod 清单与 UID/索引/相位。

## 三个演示场景（脚本自动断言）

| 场景 | 样例 Job | 过程 | 预期结论 |
|---|---|---|---|
| 迟报补齐 | `release-demo/shard-late`（completions=3，Job 已 Complete，3 Pod 均 Succeeded） | 先报索引 0/1 → 核对；再补报索引 2 → 核对 | 首次 `incomplete`，`missing_report_pods=[shard-late-2]`；补齐后 `complete_consistent` |
| 同索引重试冲突 | `release-demo/shard-retry`（completions=2；索引 0 有 Failed 尝试 + 两个 Succeeded Pod a/b） | a/b 报不同 digest，索引 1 正常 → 核对；b 以同 UID 重报与 a 一致的 digest → 再核对 | 首次 `conflict`，列出 a/b 与两个摘要分组；修正后 `complete_consistent`，事件历史 2 条 |
| 断连恢复 | `release-demo/shard-late` | 样例端 outage → 核对；失联中报索引 1/2；恢复 → 核对 | 失联时 `pending_verification/UNVERIFIED` 且上报 201；恢复后 `complete_consistent`，3 条暂存全部参与 |

附加规则检查：`release-demo/shard-gap` 的 Job 状态为 Complete 但索引 2 的 Pod 为 Failed —— 仍报 `missing_result_indices=[2]`；伪造不存在的 `pod_uid` 上报归入 `unmatched_reports[].reason=pod_uid_not_found`，不能凑齐索引。

运行自测：

```bash
pip install -r requirements-dev.txt
pytest -q
# 29 passed：reconcile 规则边界、SQLite 暂存/upsert、FastAPI 接口与失联降级、种子场景集成
```

## 对接真实 Kubernetes 集群

服务不依赖 mock 专用协议，`app/k8s_client.py` 调用的是标准 K8s API 路径。部署到集群时：

- 设置 `K8S_API_BASE`（集群内通常为 `https://kubernetes.default.svc`）；
- 自动读取 `/var/run/secrets/kubernetes.io/serviceaccount/token` 与 `ca.crt`（也可用 `K8S_BEARER_TOKEN` / `K8S_TOKEN_FILE` / `K8S_CA_FILE` 覆盖）；
- 为服务 Account 授予目标命名空间的 `batch/jobs` get 与 `pods` list 权限（示例 RBAC）：

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  namespace: release-demo
  name: shard-verify-reader
rules:
  - apiGroups: ["batch"]
    resources: ["jobs"]
    verbs: ["get"]
  - apiGroups: [""]
    resources: ["pods"]
    verbs: ["list", "get"]
```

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

生产化建议（当前为样例交付的待办）：上报鉴权（ServiceAccount token / mTLS）、摘要签名与防重放、SQLite 换 PostgreSQL、核对结果 webhook/审计落库、Prometheus 指标与发布流水线门禁集成、多副本与分页拉取 Pod。

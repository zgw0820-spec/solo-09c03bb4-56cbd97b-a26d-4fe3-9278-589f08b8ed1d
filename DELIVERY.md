# 交付说明：Indexed Job 分片结果放行核对服务（Shard Gate）

日期：2026-12-07　分支：`main`（工作区新增交付文件，未提交；按约定不主动 commit）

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

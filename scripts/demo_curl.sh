#!/usr/bin/env bash
# 人工 API 请求演示（curl 版）：迟报补齐 / 同索引重试冲突 / 断连恢复。
# 用法：
#   bash scripts/demo_curl.sh                 # 默认 http://127.0.0.1:8000 与 :8080
#   API_BASE=http://host:8000 MOCK_BASE=http://host:8080 bash scripts/demo_curl.sh
# 该脚本只做请求与打印，断言逻辑见 scripts/demo.py（python3 scripts/demo.py）。
set -u

API_BASE="${API_BASE:-http://127.0.0.1:8000}"
MOCK_BASE="${MOCK_BASE:-http://127.0.0.1:8080}"
NS="release-demo"

pp() { python3 -m json.tool 2>/dev/null || cat; }
section() { printf '\n\033[1m==== %s ====\033[0m\n' "$1"; }

curl -sS "$API_BASE/healthz" && echo
curl -sS "$MOCK_BASE/healthz" && echo

# ---------------------------------------------------------------------------
section "场景 1：迟报补齐 —— 重置 late 场景并清空暂存"
curl -sS -X POST "$MOCK_BASE/_mock/reset?scenario=late" | pp
curl -sS -X POST "$API_BASE/api/v1/admin/reports/reset" | pp

JOB_UID_LATE="00000000-1111-4111-8111-111111111101"
P0="11111111-0000-4000-8000-000000000001"
P1="11111111-0000-4000-8000-000000000002"
P2="11111111-0000-4000-8000-000000000003"
D0="sha256:$(printf 'shard-late:index-0:output-v1' | sha256sum | cut -d' ' -f1)"
D1="sha256:$(printf 'shard-late:index-1:output-v1' | sha256sum | cut -d' ' -f1)"
D2="sha256:$(printf 'shard-late:index-2:output-v1' | sha256sum | cut -d' ' -f1)"

section "1.1 先上报索引 0、1（索引 2 迟报）"
curl -sS -X POST "$API_BASE/api/v1/reports" -H 'Content-Type: application/json' -d "{
  \"namespace\":\"$NS\",\"job_name\":\"shard-late\",\"job_uid\":\"$JOB_UID_LATE\",
  \"pod_name\":\"shard-late-0\",\"pod_uid\":\"$P0\",\"index\":0,\"summary_digest\":\"$D0\"
}" | pp
curl -sS -X POST "$API_BASE/api/v1/reports" -H 'Content-Type: application/json' -d "{
  \"namespace\":\"$NS\",\"job_name\":\"shard-late\",\"job_uid\":\"$JOB_UID_LATE\",
  \"pod_name\":\"shard-late-1\",\"pod_uid\":\"$P1\",\"index\":1,\"summary_digest\":\"$D1\"
}" | pp

section "1.2 核对：应 incomplete，missing_report_pods 含 P2"
curl -sS "$API_BASE/api/v1/jobs/$NS/shard-late/verification" | pp

section "1.3 迟报补齐索引 2"
curl -sS -X POST "$API_BASE/api/v1/reports" -H 'Content-Type: application/json' -d "{
  \"namespace\":\"$NS\",\"job_name\":\"shard-late\",\"job_uid\":\"$JOB_UID_LATE\",
  \"pod_name\":\"shard-late-2\",\"pod_uid\":\"$P2\",\"index\":2,\"summary_digest\":\"$D2\"
}" | pp

section "1.4 再次核对：应 complete_consistent / RELEASE_ALLOWED"
curl -sS "$API_BASE/api/v1/jobs/$NS/shard-late/verification" | pp

# ---------------------------------------------------------------------------
section "场景 2：同索引重试冲突 —— 重置 retry 场景"
curl -sS -X POST "$MOCK_BASE/_mock/reset?scenario=retry" | pp
curl -sS -X POST "$API_BASE/api/v1/admin/reports/reset" >/dev/null

JOB_UID_RETRY="00000000-2222-4222-8222-222222222202"
RA="22222222-0000-4000-8000-0000000000a1"
RB="22222222-0000-4000-8000-0000000000b1"
R1="22222222-0000-4000-8000-000000000011"
DA="sha256:$(printf 'shard-retry-0:attempt-a:canonical-output' | sha256sum | cut -d' ' -f1)"
DB="sha256:$(printf 'shard-retry-0:attempt-b:stale-different-output' | sha256sum | cut -d' ' -f1)"
D1R="sha256:$(printf 'shard-retry-1:output-v1' | sha256sum | cut -d' ' -f1)"

section "2.1 索引 0 的两个成功 Pod(a/b) 报不同摘要，索引 1 正常"
curl -sS -X POST "$API_BASE/api/v1/reports" -H 'Content-Type: application/json' -d "{
  \"namespace\":\"$NS\",\"job_name\":\"shard-retry\",\"job_uid\":\"$JOB_UID_RETRY\",
  \"pod_name\":\"shard-retry-0-a\",\"pod_uid\":\"$RA\",\"index\":0,\"summary_digest\":\"$DA\"
}" | pp
curl -sS -X POST "$API_BASE/api/v1/reports" -H 'Content-Type: application/json' -d "{
  \"namespace\":\"$NS\",\"job_name\":\"shard-retry\",\"job_uid\":\"$JOB_UID_RETRY\",
  \"pod_name\":\"shard-retry-0-b\",\"pod_uid\":\"$RB\",\"index\":0,\"summary_digest\":\"$DB\"
}" | pp
curl -sS -X POST "$API_BASE/api/v1/reports" -H 'Content-Type: application/json' -d "{
  \"namespace\":\"$NS\",\"job_name\":\"shard-retry\",\"job_uid\":\"$JOB_UID_RETRY\",
  \"pod_name\":\"shard-retry-1\",\"pod_uid\":\"$R1\",\"index\":1,\"summary_digest\":\"$D1R\"
}" | pp

section "2.2 核对：应 conflict，conflicting_pods 列出 RA/RB 与两个摘要分组"
curl -sS "$API_BASE/api/v1/jobs/$NS/shard-retry/verification" | pp

section "2.3 修正：b 以同一 pod_uid 重报与 a 一致的摘要（upsert）"
curl -sS -X POST "$API_BASE/api/v1/reports" -H 'Content-Type: application/json' -d "{
  \"namespace\":\"$NS\",\"job_name\":\"shard-retry\",\"job_uid\":\"$JOB_UID_RETRY\",
  \"pod_name\":\"shard-retry-0-b\",\"pod_uid\":\"$RB\",\"index\":0,\"summary_digest\":\"$DA\"
}" | pp
curl -sS "$API_BASE/api/v1/report-events?pod_uid=$RB" | pp

section "2.4 再次核对：应 complete_consistent"
curl -sS "$API_BASE/api/v1/jobs/$NS/shard-retry/verification" | pp

# ---------------------------------------------------------------------------
section "场景 3：断连恢复 —— 重置 late，模拟控制面失联"
curl -sS -X POST "$MOCK_BASE/_mock/reset?scenario=late" >/dev/null
curl -sS -X POST "$API_BASE/api/v1/admin/reports/reset" >/dev/null
curl -sS -X POST "$API_BASE/api/v1/reports" -H 'Content-Type: application/json' -d "{
  \"namespace\":\"$NS\",\"job_name\":\"shard-late\",\"job_uid\":\"$JOB_UID_LATE\",
  \"pod_name\":\"shard-late-0\",\"pod_uid\":\"$P0\",\"index\":0,\"summary_digest\":\"$D0\"
}" >/dev/null

curl -sS -X POST "$MOCK_BASE/_mock/outage" -H 'Content-Type: application/json' -d '{"outage": true}' | pp

section "3.1 失联中核对：应 pending_verification / UNVERIFIED"
curl -sS "$API_BASE/api/v1/jobs/$NS/shard-late/verification" | pp

section "3.2 失联中仍可接收摘要（索引 1、2）"
curl -sS -X POST "$API_BASE/api/v1/reports" -H 'Content-Type: application/json' -d "{
  \"namespace\":\"$NS\",\"job_name\":\"shard-late\",\"job_uid\":\"$JOB_UID_LATE\",
  \"pod_name\":\"shard-late-1\",\"pod_uid\":\"$P1\",\"index\":1,\"summary_digest\":\"$D1\"
}" | pp
curl -sS -X POST "$API_BASE/api/v1/reports" -H 'Content-Type: application/json' -d "{
  \"namespace\":\"$NS\",\"job_name\":\"shard-late\",\"job_uid\":\"$JOB_UID_LATE\",
  \"pod_name\":\"shard-late-2\",\"pod_uid\":\"$P2\",\"index\":2,\"summary_digest\":\"$D2\"
}" | pp

section "3.3 恢复控制面（Compose 也可改用: docker compose stop k8s-sample / start）"
curl -sS -X POST "$MOCK_BASE/_mock/outage" -H 'Content-Type: application/json' -d '{"outage": false}' | pp

section "3.4 恢复后核对：应 complete_consistent"
curl -sS "$API_BASE/api/v1/jobs/$NS/shard-late/verification" | pp

printf '\n演示完成。带断言的自动演示请运行: python3 scripts/demo.py\n'

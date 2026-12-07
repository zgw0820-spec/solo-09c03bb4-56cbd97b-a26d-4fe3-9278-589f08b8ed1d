#!/usr/bin/env bash
# 并行名额交接 API 的人工 curl 演示（配合 scripts/demo_handover.py 的带断言版本）。
# 覆盖：分批交接、Pod 延迟退出占用、目标提额回包超时 -> 待确认 -> 续办对账、
#       同号同参续办、同号换参 409、Job 锁互斥、换 UID 停止。
#
# 用法：
#   bash scripts/demo_handover_curl.sh
#   API_BASE=http://127.0.0.1:8000 MOCK_BASE=http://127.0.0.1:8080 \
#     HANDOVER_FAULT_DELAY=8 bash scripts/demo_handover_curl.sh
#
# 前置：先用 Docker Compose 或 scripts/run_local.sh 起好两个服务；
#       若要完整看到“回包超时”，API 的 K8S_WRITE_TIMEOUT_SECONDS 需小于故障延迟
#       （Compose 已设 3s；本地 run_local.sh 默认 3s；本脚本默认故障延迟 8s）。
set -u

API_BASE="${API_BASE:-http://127.0.0.1:8000}"
MOCK_BASE="${MOCK_BASE:-http://127.0.0.1:8080}"
FAULT_DELAY="${HANDOVER_FAULT_DELAY:-8}"
NS="release-demo"
SRC="low-priority-build"
TGT="artifact-check"
SRC_UID="44444444-aaaa-4444-8444-444444444404"
TGT_UID="55555555-bbbb-4555-8555-555555555505"
OP="HO-CURL-001"

pp() { python3 -m json.tool 2>/dev/null || cat; }
section() { printf '\n\033[1m==== %s ====\033[0m\n' "$1"; }

curl -sS "$API_BASE/healthz" && echo
curl -sS "$MOCK_BASE/healthz" && echo

section "0. 重置 handover 样例场景并清空交接单"
curl -sS -X POST "$MOCK_BASE/_mock/reset?scenario=handover" | pp
curl -sS -X POST "$API_BASE/api/v1/admin/handovers/reset" | pp

section "1. 触发源 Job 两个 Pod 延迟退出（退出中仍计占用）"
curl -sS -X POST "$MOCK_BASE/_mock/pods/$NS/low-build-3/terminate" -H 'Content-Type: application/json' -d '{"delay_seconds": 0}' | pp
curl -sS -X POST "$MOCK_BASE/_mock/pods/$NS/low-build-4/terminate" -H 'Content-Type: application/json' -d '{"delay_seconds": 0}' | pp
curl -sS "$MOCK_BASE/_mock/state" | python3 -c 'import json,sys; d=json.load(sys.stdin); print("source caps:", [(j["name"], j["parallelism"], j["uid"]) for j in d["jobs"]]); print("terminating:", [(p["name"], p["phase"]) for p in d["pods"] if p.get("terminating")])'

section "2. 提交交接：操作号 $OP、名额 4、每批 1（创建即转第一批）"
curl -sS -X POST "$API_BASE/api/v1/handovers" -H 'Content-Type: application/json' -d "{
  \"operation_id\":\"$OP\", \"amount\":4, \"batch_size\":1,
  \"source\":{\"namespace\":\"$NS\",\"name\":\"$SRC\",\"uid\":\"$SRC_UID\"},
  \"target\":{\"namespace\":\"$NS\",\"name\":\"$TGT\",\"uid\":\"$TGT_UID\"}
}" | pp

section "3. 注入目标 PATCH 回包延迟 ${FAULT_DELAY}s（写入先生效）"
curl -sS -X POST "$MOCK_BASE/_mock/faults/patch-delay" -H 'Content-Type: application/json' -d "{
  \"namespace\":\"$NS\",\"name\":\"$TGT\",\"delay_seconds\":$FAULT_DELAY,\"once\":true
}" | pp

section "4. 推进第二批：目标提额回包超时 -> status=awaiting_confirmation、transferred 仍为 1"
curl -sS --max-time 30 -X POST "$API_BASE/api/v1/handovers/$OP/advance" -H 'Content-Type: application/json' -d '{}' | pp

section "5. 集群侧目标 parallelism 已为 4（写入生效，仅回包超时）"
curl -sS "$MOCK_BASE/_mock/state" | python3 -c 'import json,sys; d=json.load(sys.stdin); print([(j["name"], j["parallelism"]) for j in d["jobs"]])'

section "6. 再次 advance 对账：观测到目标已提额，批次确认且只计一次（transferred=2）"
curl -sS -X POST "$API_BASE/api/v1/handovers/$OP/advance" -H 'Content-Type: application/json' -d '{}' | pp

section "7. 第三批：退出中 Pod 仍在，occupied=max(3,5)=5"
curl -sS -X POST "$API_BASE/api/v1/handovers/$OP/advance" -H 'Content-Type: application/json' -d '{}' | python3 -c '
import json,sys
s=json.load(sys.stdin)
print("status:", s["status"], "transferred:", s["transferred"], "pending:", s["pending"])
print("source:", json.dumps(s["source"], ensure_ascii=False, indent=2))'

section "8. 两个延迟退出 Pod 真正结束"
curl -sS -X POST "$MOCK_BASE/_mock/pods/$NS/low-build-3/finish" | pp
curl -sS -X POST "$MOCK_BASE/_mock/pods/$NS/low-build-4/finish" | pp

section "9. 第四批转完：源 6->2、目标 2->6，transferred=4/pending=0"
curl -sS -X POST "$API_BASE/api/v1/handovers/$OP/advance" -H 'Content-Type: application/json' -d '{}' | pp

section "10. 同号同参重放：幂等完成，不重复计数"
curl -sS -X POST "$API_BASE/api/v1/handovers" -H 'Content-Type: application/json' -d "{
  \"operation_id\":\"$OP\", \"amount\":4, \"batch_size\":1,
  \"source\":{\"namespace\":\"$NS\",\"name\":\"$SRC\",\"uid\":\"$SRC_UID\"},
  \"target\":{\"namespace\":\"$NS\",\"name\":\"$TGT\",\"uid\":\"$TGT_UID\"}
}" | python3 -c 'import json,sys; s=json.load(sys.stdin); print(s["status"], s["transferred"], s["pending"])'

section "11. 同号换参数（amount=3）-> 409 operation_id_param_mismatch"
curl -sS -i -X POST "$API_BASE/api/v1/handovers" -H 'Content-Type: application/json' -d "{
  \"operation_id\":\"$OP\", \"amount\":3,
  \"source\":{\"namespace\":\"$NS\",\"name\":\"$SRC\",\"uid\":\"$SRC_UID\"},
  \"target\":{\"namespace\":\"$NS\",\"name\":\"$TGT\",\"uid\":\"$TGT_UID\"}
}" | sed -n '1,12p'

section "12. 查询交接详情 / 列表"
curl -sS "$API_BASE/api/v1/handovers/$OP" | pp
curl -sS "$API_BASE/api/v1/handovers" | python3 -c 'import json,sys; d=json.load(sys.stdin); print("handovers:", [(h["operation_id"], h["status"], h["transferred"], h["pending"]) for h in d["handovers"]])'

section "13. 互斥与停止（重置后）：活动交接锁 -> 第二笔 409；源换 UID -> stopped"
curl -sS -X POST "$MOCK_BASE/_mock/reset?scenario=handover" >/dev/null
curl -sS -X POST "$API_BASE/api/v1/admin/handovers/reset" >/dev/null
curl -sS -X POST "$API_BASE/api/v1/handovers" -H 'Content-Type: application/json' -d "{
  \"operation_id\":\"HO-CURL-LOCK\",\"amount\":2,\"batch_size\":1,
  \"source\":{\"namespace\":\"$NS\",\"name\":\"$SRC\",\"uid\":\"$SRC_UID\"},
  \"target\":{\"namespace\":\"$NS\",\"name\":\"$TGT\",\"uid\":\"$TGT_UID\"}
}" >/dev/null
curl -sS -i -X POST "$API_BASE/api/v1/handovers" -H 'Content-Type: application/json' -d "{
  \"operation_id\":\"HO-CURL-OTHER\",\"amount\":1,
  \"source\":{\"namespace\":\"$NS\",\"name\":\"$SRC\",\"uid\":\"$SRC_UID\"},
  \"target\":{\"namespace\":\"$NS\",\"name\":\"$TGT\",\"uid\":\"$TGT_UID\"}
}" | sed -n '1,14p'
curl -sS -X POST "$MOCK_BASE/_mock/jobs/$NS/$SRC/swap-uid" | pp
curl -sS -X POST "$API_BASE/api/v1/handovers/HO-CURL-LOCK/advance" -H 'Content-Type: application/json' -d '{}' | pp

printf '\n演示完成。带断言的完整演示请运行: python3 scripts/demo_handover.py\n'

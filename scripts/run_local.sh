#!/usr/bin/env bash
# 在没有 Docker 的机器上本地启动“核对服务 + 本地 Kubernetes 样例端”。
# 依赖：Python 3.10+，并已安装 requirements.txt（fastapi/uvicorn/httpx）。
# 若系统 Python 受 PEP 668 限制，可先：python3 -m venv .venv && . .venv/bin/activate && pip install -r requirements.txt
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

export DB_PATH="${DB_PATH:-$ROOT/data/shard_verify.db}"
export K8S_API_BASE="${K8S_API_BASE:-http://127.0.0.1:8080}"
export K8S_TIMEOUT_SECONDS="${K8S_TIMEOUT_SECONDS:-5}"
# 交接写入回包超时：demo_handover 默认注入 8s 延迟故障，3s 可稳定触发“超时待确认”
export K8S_WRITE_TIMEOUT_SECONDS="${K8S_WRITE_TIMEOUT_SECONDS:-3}"

mkdir -p "$ROOT/data" "$ROOT/logs"

echo "启动本地 Kubernetes 样例端 :8080 ..."
python3 -m uvicorn mock_k8s.server:app --host 127.0.0.1 --port 8080 \
  >"$ROOT/logs/mock-k8s.log" 2>&1 &
MOCK_PID=$!

echo "启动分片核对 FastAPI 服务 :8000 ..."
python3 -m uvicorn app.main:app --host 127.0.0.1 --port 8000 \
  >"$ROOT/logs/shard-verify.log" 2>&1 &
API_PID=$!

cleanup() {
  echo "停止进程 $API_PID $MOCK_PID ..."
  kill "$API_PID" "$MOCK_PID" 2>/dev/null || true
}
trap cleanup EXIT INT TERM

echo "等待健康检查..."
for i in $(seq 1 30); do
  if curl -fsS http://127.0.0.1:8000/healthz >/dev/null 2>&1 \
     && curl -fsS http://127.0.0.1:8080/healthz >/dev/null 2>&1; then
    echo "两个服务均已就绪。"
    echo "  API 文档: http://127.0.0.1:8000/docs"
    echo "  核对演示: python3 scripts/demo.py"
    echo "  交接演示: python3 scripts/demo_handover.py"
    echo "  日志目录: $ROOT/logs/"
    echo "按 Ctrl+C 停止。"
    wait
    exit 0
  fi
  sleep 1
done

echo "服务未能在 30s 内就绪，最近日志："
tail -n 40 "$ROOT/logs/mock-k8s.log" || true
tail -n 40 "$ROOT/logs/shard-verify.log" || true
exit 1

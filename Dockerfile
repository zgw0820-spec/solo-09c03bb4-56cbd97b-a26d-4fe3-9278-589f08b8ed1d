FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

# 先装依赖以利用层缓存
COPY requirements.txt requirements-dev.txt ./
RUN pip install --no-cache-dir -r requirements.txt

# 拷贝源码（核对服务与本地 K8s 样例端共用同一镜像，用 command 区分启动模块）
COPY app ./app
COPY mock_k8s ./mock_k8s
COPY scripts ./scripts

RUN useradd --create-home --uid 10001 appuser \
    && mkdir -p /data \
    && chown -R appuser:appuser /data /app
USER appuser

ENV DB_PATH=/data/shard_verify.db \
    K8S_API_BASE=http://k8s-sample:8080 \
    K8S_TIMEOUT_SECONDS=5

EXPOSE 8000

# 默认启动核对服务；k8s-sample 服务在 compose 中覆盖 command 为 mock_k8s.server:app
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]

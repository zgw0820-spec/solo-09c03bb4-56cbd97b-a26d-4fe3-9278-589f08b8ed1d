"""运行配置：全部来自环境变量，便于本地直跑与 Docker Compose 复用。"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


def _env_float(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, str(default)))
    except (TypeError, ValueError):
        return default


def _read_service_account_token() -> str | None:
    """容器内运行时，读取 Kubernetes ServiceAccount 挂载的令牌。"""
    token_file = os.environ.get(
        "K8S_TOKEN_FILE",
        "/var/run/secrets/kubernetes.io/serviceaccount/token",
    )
    try:
        return Path(token_file).read_text(encoding="utf-8").strip() or None
    except OSError:
        return None


def _default_ca_file() -> str | None:
    ca_file = os.environ.get("K8S_CA_FILE")
    if ca_file:
        return ca_file
    candidate = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"
    if os.path.exists(candidate):
        return candidate
    return None


@dataclass(frozen=True)
class Settings:
    db_path: str = os.environ.get("DB_PATH", "data/shard_verify.db")
    k8s_api_base: str = os.environ.get("K8S_API_BASE", "http://127.0.0.1:8080").rstrip("/")
    k8s_timeout_seconds: float = _env_float("K8S_TIMEOUT_SECONDS", 5.0)
    # 交接写入（PATCH parallelism）的回包超时；超时后批次标为待确认并按集群实况对账。
    k8s_write_timeout_seconds: float = _env_float("K8S_WRITE_TIMEOUT_SECONDS", 4.0)
    k8s_bearer_token: str | None = os.environ.get("K8S_BEARER_TOKEN") or _read_service_account_token()
    k8s_ca_file: str | None = _default_ca_file()
    # 样例/演示用途：允许清空暂存区。生产环境可置 0 关闭。
    admin_reset_enabled: bool = os.environ.get("ADMIN_RESET_ENABLED", "1") not in ("0", "false", "False", "no")
    demo_mode: bool = os.environ.get("DEMO_MODE", "1") not in ("0", "false", "False", "no")

    @property
    def k8s_verify(self) -> bool | str:
        """httpx 的 verify 参数：https + 挂载 CA 时校验，否则不校验（样例端为 http）。"""
        if self.k8s_api_base.startswith("https://"):
            return self.k8s_ca_file or True
        return False


_settings: Settings | None = None


def get_settings() -> Settings:
    global _settings
    if _settings is None:
        _settings = Settings()
    return _settings


def override_settings(settings: Settings) -> None:
    """测试注入用。"""
    global _settings
    _settings = settings

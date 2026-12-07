"""Worker 配置、worker id 持久化与启动校验。"""

from __future__ import annotations

import contextlib
import logging
import os
import re
import socket
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlparse

log = logging.getLogger("dispatch_worker")

BASE36 = "0123456789abcdefghijklmnopqrstuvwxyz"
WORKER_ID_RE_LEN = 24
DEFAULT_ID_FILE = Path("/var/lib/vram-dispatch/worker-id")
FALLBACK_ID_FILE = Path.home() / ".local/state/vram-dispatch/worker-id"


class ConfigError(RuntimeError):
    pass


@dataclass
class Config:
    control_plane_url: str
    token: str
    worker_id: str
    name: str
    runners_path: Path
    id_file: Path
    artifact_roots: tuple[Path, ...] = (Path("/tmp"), Path("/var/tmp"))  # noqa: S108
    loading_timeout_sec: float = 300.0
    log_level: str = "INFO"

    @classmethod
    def from_env(cls, env: dict[str, str]) -> Config:
        base = env.get("CONTROL_PLANE_URL", "").strip()
        if not base:
            raise ConfigError("缺少必填环境变量 CONTROL_PLANE_URL")
        parsed = urlparse(base)
        if parsed.scheme not in ("http", "https") or not parsed.netloc:
            raise ConfigError(f"CONTROL_PLANE_URL 不是合法 http(s) 地址：{base!r}")
        token = env.get("WORKER_TOKEN", "").strip()
        if not token:
            raise ConfigError("缺少必填环境变量 WORKER_TOKEN")
        if len(token) < 16:
            raise ConfigError("WORKER_TOKEN 至少 16 字符")
        if re.search(r"change[-_]?me|replace[-_]?me|example|dev[-_]", token, re.I):
            raise ConfigError("WORKER_TOKEN 还是示例里的占位令牌")
        if len(set(token)) < 6:
            raise ConfigError("WORKER_TOKEN 熵太低，重复字符太多")
        raw_runners = env.get("RUNNERS_CONFIG", "").strip()
        if not raw_runners:
            raise ConfigError("缺少必填环境变量 RUNNERS_CONFIG（指向 YAML 清单）")
        runners_path = Path(raw_runners).expanduser()
        if not runners_path.is_file():
            raise ConfigError(f"RUNNERS_CONFIG 指向的文件不存在：{runners_path}")
        roots_raw = env.get("ARTIFACT_ROOTS") or "/tmp:/var/tmp"  # noqa: S108
        artifact_roots = tuple(
            Path(part).expanduser().resolve() for part in roots_raw.split(":") if part.strip()
        )
        if not artifact_roots:
            raise ConfigError("ARTIFACT_ROOTS 至少要给一个目录")
        id_file = Path(env.get("WORKER_ID_FILE") or DEFAULT_ID_FILE).expanduser()
        worker_id = resolve_worker_id(env.get("WORKER_ID"), id_file)
        name = env.get("WORKER_NAME", "").strip() or socket.gethostname()
        try:
            loading_timeout = float(env.get("LOADING_TIMEOUT_SEC", "300"))
        except ValueError:
            raise ConfigError("LOADING_TIMEOUT_SEC 必须是数字") from None
        if loading_timeout <= 0:
            raise ConfigError("LOADING_TIMEOUT_SEC 必须大于 0")
        return cls(
            control_plane_url=base,
            token=token,
            worker_id=worker_id,
            name=name,
            runners_path=runners_path,
            id_file=id_file,
            artifact_roots=artifact_roots,
            loading_timeout_sec=loading_timeout,
            log_level=env.get("LOG_LEVEL", "INFO").upper(),
        )


def generate_worker_id() -> str:
    raw = os.urandom(WORKER_ID_RE_LEN)
    return "wkr_" + "".join(BASE36[byte % len(BASE36)] for byte in raw)


def _valid_worker_id(value: str | None) -> bool:
    if not value or not value.startswith("wkr_"):
        return False
    if len(value) != len("wkr_") + WORKER_ID_RE_LEN:
        return False
    return all(ch in BASE36 for ch in value[4:])


def _write_id(path: Path, worker_id: str) -> bool:
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(path.name + ".tmp")
        tmp.write_text(worker_id + "\n", encoding="ascii")
        tmp.replace(path)
        return True
    except OSError as exc:
        log.warning("写 worker id 到 %s 失败：%s", path, exc)
        return False


def resolve_worker_id(raw: str | None, id_file: Path) -> str:
    """WORKER_ID 优先；否则读文件；都没有就生成并持久化（不可写则退到用户目录）。"""
    if raw:
        value = raw.strip()
        if not _valid_worker_id(value):
            raise ConfigError(f"WORKER_ID 格式不对（应为 wkr_ 加 24 位 base36）：{value!r}")
        return value
    with contextlib.suppress(OSError):
        stored = id_file.read_text(encoding="ascii").strip()
        if _valid_worker_id(stored):
            return stored
    worker_id = generate_worker_id()
    if id_file != FALLBACK_ID_FILE and not _write_id(id_file, worker_id):
        log.warning("改存到 %s", FALLBACK_ID_FILE)
        _write_id(FALLBACK_ID_FILE, worker_id)
    elif id_file == FALLBACK_ID_FILE:
        _write_id(id_file, worker_id)
    return worker_id



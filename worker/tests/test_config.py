"""启动校验、worker id 持久化、runner 清单解析。"""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from dispatch_worker import config as worker_config
from dispatch_worker import main as worker_main
from dispatch_worker.admission import Policy
from dispatch_worker.client import ControlPlaneError
from dispatch_worker.runner import RunnerConfigError, load_config


def base_env(tmp_path: Path) -> dict[str, str]:
    runners = tmp_path / "runners.yaml"
    runners.write_text(
        "reserveMib: 2048\n"
        "runners:\n"
        "  - modelKey: m1\n"
        "    url: http://127.0.0.1:9000\n"
        "    needMib: 100\n",
        encoding="utf-8",
    )
    return {
        "CONTROL_PLANE_URL": "http://127.0.0.1:3700",
        "WORKER_TOKEN": "worker-secret-0001",
        "RUNNERS_CONFIG": str(runners),
        "WORKER_ID_FILE": str(tmp_path / "id" / "worker-id"),
    }


def test_missing_control_plane_url(tmp_path):
    env = base_env(tmp_path)
    env.pop("CONTROL_PLANE_URL")
    with pytest.raises(worker_main.ConfigError, match="CONTROL_PLANE_URL"):
        worker_main.Config.from_env(env)


def test_missing_token(tmp_path):
    env = base_env(tmp_path)
    env.pop("WORKER_TOKEN")
    with pytest.raises(worker_main.ConfigError, match="WORKER_TOKEN"):
        worker_main.Config.from_env(env)


def test_placeholder_and_short_token(tmp_path):
    env = base_env(tmp_path)
    env["WORKER_TOKEN"] = "change-me-worker-token"
    with pytest.raises(worker_main.ConfigError, match="占位"):
        worker_main.Config.from_env(env)
    env["WORKER_TOKEN"] = "short"
    with pytest.raises(worker_main.ConfigError, match="16"):
        worker_main.Config.from_env(env)


def test_artifact_roots(tmp_path):
    env = base_env(tmp_path)
    assert worker_main.Config.from_env(env).artifact_roots == (
        Path("/tmp").resolve(),
        Path("/var/tmp").resolve(),
    )
    env["ARTIFACT_ROOTS"] = f"{tmp_path}:/tmp"
    assert worker_main.Config.from_env(env).artifact_roots[0] == tmp_path.resolve()


def test_missing_runners_config(tmp_path):
    env = base_env(tmp_path)
    env.pop("RUNNERS_CONFIG")
    with pytest.raises(worker_main.ConfigError, match="RUNNERS_CONFIG"):
        worker_main.Config.from_env(env)


def test_runners_config_must_exist(tmp_path):
    env = base_env(tmp_path)
    env["RUNNERS_CONFIG"] = str(tmp_path / "nope.yaml")
    with pytest.raises(worker_main.ConfigError, match="不存在"):
        worker_main.Config.from_env(env)


def test_bad_url_and_timeout(tmp_path):
    env = base_env(tmp_path)
    env["CONTROL_PLANE_URL"] = "ftp://x"
    with pytest.raises(worker_main.ConfigError, match="http"):
        worker_main.Config.from_env(env)
    env["CONTROL_PLANE_URL"] = "http://127.0.0.1:3700"
    env["LOADING_TIMEOUT_SEC"] = "abc"
    with pytest.raises(worker_main.ConfigError, match="LOADING_TIMEOUT_SEC"):
        worker_main.Config.from_env(env)


def test_worker_id_generated_and_persisted(tmp_path):
    env = base_env(tmp_path)
    cfg = worker_main.Config.from_env(env)
    assert cfg.worker_id.startswith("wkr_")
    assert len(cfg.worker_id) == 4 + 24
    stored = Path(env["WORKER_ID_FILE"]).read_text().strip()
    assert stored == cfg.worker_id
    assert worker_main.Config.from_env(env).worker_id == cfg.worker_id


def test_explicit_worker_id(tmp_path):
    env = base_env(tmp_path)
    env["WORKER_ID"] = "wkr_" + "a1" * 12
    assert worker_main.Config.from_env(env).worker_id == "wkr_" + "a1" * 12


def test_bad_worker_id(tmp_path):
    env = base_env(tmp_path)
    env["WORKER_ID"] = "wkr_short"
    with pytest.raises(worker_main.ConfigError, match="格式"):
        worker_main.Config.from_env(env)


def test_unwritable_id_dir_falls_back(tmp_path, monkeypatch):
    primary = tmp_path / "ro" / "worker-id"
    primary.parent.mkdir()
    os.chmod(primary.parent, 0o500)
    fallback = tmp_path / "fallback" / "worker-id"
    monkeypatch.setattr(worker_config, "FALLBACK_ID_FILE", fallback)
    worker_id = worker_main.resolve_worker_id(None, primary)
    assert (fallback).read_text().strip() == worker_id


def test_check_config_cli_ok(tmp_path, monkeypatch, capsys):
    env = base_env(tmp_path)
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    assert worker_main.main(["--check-config"]) == 0
    assert "配置 OK" in capsys.readouterr().out


def test_cli_missing_env_exits_one(monkeypatch, capsys):
    for key in ("CONTROL_PLANE_URL", "WORKER_TOKEN", "RUNNERS_CONFIG", "WORKER_ID"):
        monkeypatch.delenv(key, raising=False)
    assert worker_main.main([]) == 1
    assert "启动失败" in capsys.readouterr().err


def write_yaml(tmp_path: Path, text: str) -> Path:
    path = tmp_path / "runners.yaml"
    path.write_text(text, encoding="utf-8")
    return path


def test_load_config_full(tmp_path):
    path = write_yaml(
        tmp_path,
        """
reserveMib: 2048
gpuIndex: 1
idleReleaseSec: 30
runners:
  - modelKey: m1
    command: ["python", "-m", "stub", "--port", "{port}"]
    needMib: 100
    policy: ephemeral
    healthSec: 7
""",
    )
    cfg = load_config(path)
    spec = cfg.runners["m1"]
    assert cfg.reserve_mib == 2048
    assert cfg.gpu_index == 1
    assert cfg.idle_release_sec == 30
    assert spec.policy is Policy.EPHEMERAL
    assert spec.runtime_headroom_mib == 1500
    assert spec.health_sec == 7


@pytest.mark.parametrize(
    "text",
    [
        "reserveMib: 1\n",
        "reserveMib: 1\nrunners: []\n",
        "reserveMib: 1\nrunners:\n  - url: http://127.0.0.1:1\n    needMib: 1\n",
        "reserveMib: 1\nrunners:\n  - modelKey: BAD\n    url: http://127.0.0.1:1\n    needMib: 1\n",
        "reserveMib: 1\nrunners:\n  - modelKey: m1\n    url: http://127.0.0.1:1\n",
        "reserveMib: 1\nrunners:\n  - modelKey: m1\n    url: http://127.0.0.1\n    needMib: 1\n",
        "reserveMib: 1\nrunners:\n  - modelKey: m1\n    command: ['x']\n    needMib: 1\n",
        "reserveMib: 1\nrunners:\n  - modelKey: m1\n    url: http://127.0.0.1:1\n    needMib: 1\n"
        "    policy: nope\n",
        "reserveMib: 1\nrunners:\n  - modelKey: m1\n    url: http://127.0.0.1:1\n    needMib: 1\n"
        "  - modelKey: m1\n    url: http://127.0.0.1:2\n    needMib: 1\n",
        "reserveMib: 1\nrunners: 3\n",
    ],
)
def test_load_config_errors(tmp_path, text):
    with pytest.raises(RunnerConfigError):
        load_config(write_yaml(tmp_path, text))


def test_load_config_missing_file_and_bad_yaml(tmp_path):
    with pytest.raises(RunnerConfigError, match="读不到"):
        load_config(tmp_path / "nope.yaml")
    path = write_yaml(tmp_path, "runners: [\n")
    with pytest.raises(RunnerConfigError, match="YAML"):
        load_config(path)


def test_unauthorized_is_control_plane_error():
    from dispatch_worker.client import Unauthorized

    assert issubclass(Unauthorized, ControlPlaneError)

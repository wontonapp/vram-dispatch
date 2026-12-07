"""用假控制面驱动假 worker 的端到端测试。"""

from __future__ import annotations

import hashlib
import json
import os
import re
import signal
import subprocess
import sys
import threading
import time
from collections import deque
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import httpx
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import fake_worker

JOB_ID = re.compile(r"^job_[0-9a-z]{24}$")
WORKER_ID = re.compile(r"^wkr_[0-9a-z]{24}$")


def wait_until(predicate, timeout: float = 8.0, description: str = "") -> None:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if predicate():
            return
        time.sleep(0.01)
    raise AssertionError(f"等待超时: {description}")


class FakeControlPlane:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.jobs: deque[dict] = deque()
        self.registers: list[dict] = []
        self.heartbeats: list[dict] = []
        self.polls: list[dict] = []
        self.leases: list[dict] = []
        self.insufficient: list[dict] = []
        self.completed: list[dict] = []
        self.failed: list[dict] = []
        self.cancelled: list[dict] = []
        self.unregisters: list[dict] = []
        self.artifacts: dict[str, dict[str, dict]] = {}
        self.heartbeat_cancels: list[str] = []
        self.worker_id: str | None = None
        self.poll_cancels: set[str] = set()
        self.lease_cancels: set[str] = set()
        self.poll_hold = 0.03
        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), _ControlHandler)
        self.httpd.daemon_threads = True
        self.httpd.cp = self  # type: ignore[attr-defined]
        self.port = self.httpd.server_address[1]
        self.url = f"http://127.0.0.1:{self.port}"
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self.thread.start()

    def close(self) -> None:
        self.httpd.shutdown()
        self.httpd.server_close()

    def enqueue_with_poll_cancel(self) -> str:
        job_id = self.enqueue()
        with self.lock:
            self.poll_cancels.add(job_id)
        return job_id
    def enqueue(self, model_key: str = "fake-image") -> str:
        job_id = "job_" + fake_worker.base36(os.urandom(16), 24)
        with self.lock:
            self.jobs.append(
                {
                    "jobId": job_id,
                    "modelKey": model_key,
                    "input": {"prompt": "测试图"},
                    "timeoutSec": 180,
                    "costUnits": 1,
                }
            )
        return job_id

    def set_job(self, job_id: str) -> str:
        with self.lock:
            self.jobs.append({"jobId": job_id, "modelKey": "fake-image", "input": {}})
        return job_id


class _ControlHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt: str, *args) -> None:
        pass

    @property
    def cp(self) -> FakeControlPlane:
        return self.server.cp  # type: ignore[attr-defined]

    def _body(self) -> dict:
        length = int(self.headers.get("Content-Length") or 0)
        if not length:
            return {}
        return json.loads(self.rfile.read(length))

    def _send(self, status: int, payload: dict | None = None) -> None:
        body = b"" if payload is None else json.dumps(payload).encode()
        self.send_response(status)
        if payload is not None:
            self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if body:
            self.wfile.write(body)

    def do_POST(self) -> None:
        cp = self.cp
        body = self._body()
        parts = self.path.strip("/").split("/")
        if self.path == "/internal/workers/register":
            with cp.lock:
                cp.registers.append(body)
            cp.worker_id = body["workerId"]
            self._send(
                200,
                {
                    "protocol": 1,
                    "reserveMib": 2048,
                    "heartbeatSec": 0.1,
                    "pollHoldSec": 0.3,
                    "leaseSec": 0.15,
                    "leaseTtlSec": 30,
                    "idleReleaseSec": 600,
                },
            )
            return
        if len(parts) == 4 and parts[0:2] == ["internal", "workers"]:
            self._worker_post(parts[2], parts[3], body)
            return
        if len(parts) == 4 and parts[0] == "internal" and parts[1] == "jobs":
            self._job_post(parts[2], parts[3], body)
            return
        self._send(404, {"error": "unknown"})

    def _worker_post(self, worker_id: str, action: str, body: dict) -> None:
        cp = self.cp
        if action == "heartbeat":
            with cp.lock:
                cp.heartbeats.append(body)
                cancels = list(cp.heartbeat_cancels)
                cp.heartbeat_cancels.clear()
            self._send(200, {"cancels": cancels, "drain": False})
            return
        if action == "poll":
            with cp.lock:
                cp.polls.append(body)
            with cp.lock:
                job = cp.jobs.popleft() if cp.jobs else None
            if job is None:
                time.sleep(cp.poll_hold)
                with cp.lock:
                    job = cp.jobs.popleft() if cp.jobs else None
            if job is None:
                self._send(204)
            else:
                cancels = [j for j in cp.poll_cancels if j == job["jobId"]]
                cp.poll_cancels.clear()
                self._send(200, {"job": job, "cancels": cancels})
            return
        if action == "unregister":
            with cp.lock:
                cp.unregisters.append({"workerId": worker_id, "at": time.time()})
            self._send(200, {})
            return
        self._send(404, {"error": "unknown"})

    def _job_post(self, job_id: str, action: str, body: dict) -> None:
        cp = self.cp
        record = {"jobId": job_id, "body": body, "headers": dict(self.headers), "at": time.time()}
        if self.headers.get("X-Worker-Id") != cp.worker_id:
            self._send(422, {"error": "missing worker id"})
            return
        if action == "lease":
            with cp.lock:
                cp.leases.append(record)
                cancel = job_id in cp.lease_cancels
            self._send(200, {"cancel": cancel})
            return
        if action == "insufficient":
            with cp.lock:
                cp.insufficient.append(record)
            self._send(200, {"status": "queued"})
            return
        if action == "complete":
            with cp.lock:
                stored = cp.artifacts.get(job_id, {})
                wanted = {art["name"]: art for art in body.get("artifacts", [])}
                ok = set(wanted) == set(stored) and all(
                    wanted[name]["sha256"] == stored[name]["sha256"]
                    and wanted[name]["bytes"] == stored[name]["bytes"]
                    for name in wanted
                )
                cp.completed.append({**record, "consistent": ok})
            self._send(200 if ok else 422, {"status": "succeeded" if ok else "invalid"})
            return
        if action == "fail":
            with cp.lock:
                cp.failed.append(record)
            self._send(200, {})
            return
        if action == "cancelled":
            with cp.lock:
                cp.cancelled.append(record)
            self._send(200, {})
            return
        self._send(404, {"error": "unknown"})

    def do_PUT(self) -> None:
        parts = self.path.strip("/").split("/")
        if parts[3] != "artifacts":
            self._send(404, {"error": "unknown"})
            return
        if self.headers.get("X-Worker-Id") != self.cp.worker_id:
            self._send(422, {"error": "missing worker id"})
            return
        job_id, name = parts[2], parts[4]
        length = int(self.headers.get("Content-Length") or 0)
        content = self.rfile.read(length)
        meta = {
            "name": name, "mime": self.headers.get("X-Artifact-Mime", ""),
            "bytes": len(content), "headers": dict(self.headers),
            "sha256": hashlib.sha256(content).hexdigest(),
            "content": content.decode("utf-8", "replace"),
        }
        self.cp.artifacts.setdefault(job_id, {})[name] = meta
        self._send(200, {k: meta[k] for k in ("name", "bytes", "sha256")})


@pytest.fixture
def cp():
    plane = FakeControlPlane()
    try:
        yield plane
    finally:
        plane.close()


def base_env(cp: FakeControlPlane, **extra: str) -> dict[str, str]:
    env = {
        "CONTROL_PLANE_URL": cp.url,
        "WORKER_TOKEN": "secret-token",
        "FAKE_NAME": f"fake-{time.monotonic_ns()}",
        "FAKE_ADMIN_PORT": "0",
        "FAKE_JOB_SEC": "0.3",
        "FAKE_FREE_MIB": "30000",
        "FAKE_TOTAL_MIB": "32768",
    }
    env.update(extra)
    return env


@contextmanager
def running_worker(cp: FakeControlPlane, **extra: str):
    worker = fake_worker.FakeWorker(fake_worker.Settings.from_env(base_env(cp, **extra)))
    thread = threading.Thread(target=worker.run, daemon=True)
    thread.start()
    wait_until(lambda: cp.registers, description="注册")
    try:
        yield worker
    finally:
        worker.request_stop()
        thread.join(5)
        assert not thread.is_alive()


def admin_get(worker: fake_worker.FakeWorker, path: str) -> httpx.Response:
    return httpx.get(f"http://127.0.0.1:{worker.admin.port}{path}", timeout=5, trust_env=False)


def admin_post(worker: fake_worker.FakeWorker, path: str, body: dict | None = None) -> httpx.Response:
    return httpx.post(
        f"http://127.0.0.1:{worker.admin.port}{path}",
        json=body or {},
        timeout=5,
        trust_env=False,
    )


def test_missing_required_env():
    with pytest.raises(fake_worker.ConfigError, match="CONTROL_PLANE_URL"):
        fake_worker.Settings.from_env({})
    with pytest.raises(fake_worker.ConfigError, match="WORKER_TOKEN"):
        fake_worker.Settings.from_env({"CONTROL_PLANE_URL": "http://x"})
    with pytest.raises(fake_worker.ConfigError, match="FAKE_FREE_MIB"):
        fake_worker.Settings.from_env(
            {"CONTROL_PLANE_URL": "http://x", "WORKER_TOKEN": "t", "FAKE_FREE_MIB": "999999"}
        )


def test_worker_id_is_stable():
    first = fake_worker.worker_id_for("fake-1")
    assert first == fake_worker.worker_id_for("fake-1")
    assert first != fake_worker.worker_id_for("fake-2")
    assert WORKER_ID.match(first)


def test_register_payload(cp):
    with running_worker(cp) as worker:
        body = cp.registers[0]
        assert body["workerId"] == worker.settings.worker_id
        assert WORKER_ID.match(body["workerId"])
        assert body["name"] == worker.name
        assert body["vramTotalMib"] == 32768
        assert body["models"] == [
            {
                "modelKey": "fake-image",
                "needMib": 23500,
                "runtimeHeadroomMib": 1500,
                "loadSecEst": 1,
                "policy": "on_demand",
            }
        ]


def test_heartbeat_reports_configured_memory(cp):
    with running_worker(cp):
        wait_until(lambda: cp.heartbeats, description="心跳")
        heartbeat = cp.heartbeats[0]
        assert heartbeat["freeMib"] == 30000
        assert heartbeat["externalUsedMib"] == 0
        assert heartbeat["loadedModels"] == []
        assert heartbeat["state"] == "ready"


def test_job_progress_artifact_and_complete(cp):
    with running_worker(cp):
        job_id = cp.enqueue()
        assert JOB_ID.match(job_id)
        wait_until(lambda: cp.completed, description="完成")
        assert cp.completed[0]["consistent"] is True
        artifact = cp.artifacts[job_id]["fake-" + job_id + ".txt"]
        assert job_id in artifact["content"]
        progresses = [x["body"]["progress"] for x in cp.leases]
        assert progresses[0] == 0.0
        assert progresses[-2] == 1.0
        assert sorted({x["body"]["step"] for x in cp.leases}) == list(range(11))
        assert any(lease["body"]["stage"] == "uploading" for lease in cp.leases)
        assert cp.failed == [] and cp.cancelled == []


def test_task_requests_carry_worker_id(cp):
    with running_worker(cp) as worker:
        job_id = cp.enqueue()
        wait_until(lambda: cp.completed, description="完成")
        assert cp.leases and cp.completed
        for record in [*cp.leases, *cp.completed]:
            assert record["headers"]["X-Worker-Id"] == worker.settings.worker_id
        artifact = cp.artifacts[job_id]["fake-" + job_id + ".txt"]
        assert artifact["headers"]["X-Worker-Id"] == worker.settings.worker_id


def test_poll_cancel_of_reassigned_job_is_ignored(cp):
    with running_worker(cp):
        cp.enqueue_with_poll_cancel()
        wait_until(lambda: cp.completed, description="完成")
        assert cp.cancelled == []


def test_lease_cancel_stops_job(cp):
    with running_worker(cp, FAKE_JOB_SEC="2.0"):
        job_id = cp.enqueue()
        wait_until(lambda: any(x["jobId"] == job_id for x in cp.leases), description="首个租约")
        cp.lease_cancels.add(job_id)
        wait_until(lambda: cp.cancelled, description="cancelled")
        assert cp.cancelled[0]["body"]["reason"] == "user"
        assert cp.completed == [] and cp.failed == []


def test_heartbeat_cancel_stops_job(cp):
    with running_worker(cp, FAKE_JOB_SEC="2.0"):
        job_id = cp.enqueue()
        wait_until(lambda: any(x["jobId"] == job_id for x in cp.leases), description="首个租约")
        cp.heartbeat_cancels.append(job_id)
        wait_until(lambda: cp.cancelled, description="cancelled")
        assert cp.cancelled[0]["jobId"] == job_id
        assert cp.completed == []


@pytest.mark.parametrize(
    ("mode", "code", "retryable"),
    [
        ("runner_crashed", "runner_crashed", True),
        ("invalid_input", "invalid_input", False),
        ("oom_input_too_large", "vram_preempted", True),
    ],
)
def test_fail_modes(cp, mode, code, retryable):
    with running_worker(cp, FAKE_FAIL_MODE=mode):
        job_id = cp.enqueue()
        wait_until(lambda: cp.failed, description="失败上报")
        record = cp.failed[0]
        assert record["jobId"] == job_id
        assert record["body"]["code"] == code
        assert record["body"]["retryable"] is retryable
        assert record["body"]["message"]
        assert cp.completed == []


def test_fail_rate_is_reproducible(cp):
    with running_worker(cp, FAKE_FAIL_RATE="1", FAKE_SEED="7"):
        cp.set_job("job_" + fake_worker.base36(b"seed-job", 24))
        wait_until(lambda: cp.failed, description="失败上报")
        assert cp.failed[0]["body"]["code"] == "runner_crashed"


def test_insufficient_when_free_memory_too_low(cp):
    with running_worker(cp, FAKE_FREE_MIB="9000"):
        job_id = cp.enqueue()
        wait_until(lambda: cp.insufficient, description="insufficient")
        record = cp.insufficient[0]
        assert record["jobId"] == job_id
        assert record["body"]["freeMib"] == 9000
        time.sleep(0.2)
        assert [x for x in cp.leases if x["jobId"] == job_id] == []
        assert cp.completed == []


def test_admin_state_and_live_config(cp):
    with running_worker(cp) as worker:
        state = admin_get(worker, "/admin/state").json()
        assert state["name"] == worker.name
        assert state["freeMib"] == 30000
        assert state["loadedModels"] == []
        response = admin_post(worker, "/admin/config", {"freeMib": 5000, "externalMib": 1000})
        assert response.status_code == 200
        state = admin_get(worker, "/admin/state").json()
        assert state["freeMib"] == 5000 and state["externalMib"] == 1000
        wait_until(
            lambda: any(h["freeMib"] == 5000 for h in cp.heartbeats), description="新显存心跳"
        )
        assert any(h["freeMib"] == 5000 and h["externalUsedMib"] == 1000 for h in cp.heartbeats)
        bad = admin_post(worker, "/admin/config", {"freeMib": 999999})
        assert bad.status_code == 400 and "freeMib" in bad.json()["error"]
        bad = admin_post(worker, "/admin/config", {"failMode": "nope"})
        assert bad.status_code == 400


def test_admin_crash_stops_polling_and_recover_resumes(cp):
    with running_worker(cp) as worker:
        wait_until(lambda: cp.polls, description="正常轮询")
        response = admin_post(worker, "/admin/crash")
        assert response.status_code == 200 and response.json()["crashed"] is True
        time.sleep(0.2)
        poll_count = len(cp.polls)
        job_id = cp.enqueue()
        time.sleep(0.3)
        assert len(cp.polls) == poll_count
        assert [x for x in cp.leases if x["jobId"] == job_id] == []
        admin_post(worker, "/admin/recover")
        wait_until(lambda: len(cp.polls) > poll_count, description="恢复轮询")
        wait_until(lambda: any(x["jobId"] == job_id for x in cp.leases), description="领单")


def test_admin_oom_fails_next_run(cp):
    with running_worker(cp) as worker:
        assert admin_post(worker, "/admin/oom").json()["oomArmed"] is True
        job_id = cp.enqueue()
        wait_until(lambda: cp.failed, description="失败上报")
        assert cp.failed[0]["jobId"] == job_id
        assert cp.failed[0]["body"]["code"] == "vram_preempted"
        assert admin_get(worker, "/admin/state").json()["oomArmed"] is False
        cp.enqueue()
        wait_until(lambda: cp.completed, description="下一单成功")


def test_model_switch_unloads_previous(cp):
    models = json.dumps(
        [
            {"modelKey": "a", "needMib": 10000, "policy": "on_demand"},
            {"modelKey": "b", "needMib": 10000, "policy": "on_demand"},
        ]
    )
    with running_worker(cp, FAKE_MODELS=models) as worker:
        cp.enqueue("a")
        wait_until(lambda: cp.completed, description="任务 a")
        state = admin_get(worker, "/admin/state").json()
        assert state["loadedModels"] == ["a"]
        assert state["freeMib"] == 20000
        cp.enqueue("b")
        wait_until(lambda: len(cp.completed) == 2, description="任务 b")
        state = admin_get(worker, "/admin/state").json()
        assert state["loadedModels"] == ["b"]
        assert [u["modelKey"] for u in state["unloads"]] == ["a"]


def test_ephemeral_model_unloads_after_run(cp):
    models = json.dumps([{"modelKey": "eph", "needMib": 10000, "policy": "ephemeral"}])
    with running_worker(cp, FAKE_MODELS=models) as worker:
        cp.enqueue("eph")
        wait_until(lambda: cp.completed, description="完成")
        wait_until(
            lambda: admin_get(worker, "/admin/state").json()["loadedModels"] == [],
            description="卸载",
        )


def test_stop_unregisters(cp):
    with running_worker(cp):
        pass
    assert cp.unregisters


def test_sigterm_unregisters_and_exits_cleanly(cp):
    script = Path(__file__).resolve().parents[1] / "fake_worker.py"
    env = {**os.environ, **base_env(cp)}
    proc = subprocess.Popen([sys.executable, str(script)], env=env)
    try:
        wait_until(lambda: cp.registers, description="注册")
        proc.send_signal(signal.SIGTERM)
        assert proc.wait(5) == 0
        assert cp.unregisters
    finally:
        if proc.poll() is None:
            proc.kill()

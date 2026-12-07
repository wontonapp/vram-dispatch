"""测试公共件：假 NVML、假 Runner HTTP 服务、假控制面、最小配置。"""

from __future__ import annotations

import hashlib
import json
import threading
import time
from dataclasses import replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import httpx
import pytest

from dispatch_worker.admission import ModelSpec, Policy
from dispatch_worker.client import ControlPlane
from dispatch_worker.nvml import NvmlUnavailable, Sample


class FakeProbe:
    """可控显存：load/unload 回调直接改 used。"""

    def __init__(self, total_mib: int = 30000, used_mib: int = 2000) -> None:
        self.total_mib = total_mib
        self.used_mib = used_mib
        self.floor_mib = 0
        self._baseline = 0
        self.error = False

    def sample(self, roots=()) -> Sample:
        if self.error:
            raise NvmlUnavailable("driver gone")
        managed = min(self.floor_mib, self.used_mib)
        return Sample(
            total_mib=self.total_mib,
            used_mib=self.used_mib,
            managed_mib=managed,
            external_mib=max(0, self.used_mib - managed),
            free_mib=max(0, self.total_mib - self.used_mib),
        )

    def begin_load_estimate(self) -> None:
        self._baseline = self.used_mib

    def commit_load_estimate(self) -> int:
        delta = max(0, self.used_mib - self._baseline)
        self.floor_mib = max(self.floor_mib, delta)
        return delta

    def clear_managed_floor(self) -> None:
        self.floor_mib = 0

    def open(self) -> None:
        pass

    def close(self) -> None:
        pass

    @property
    def name(self) -> str:
        return "Fake GPU"


class FakeRunner:
    """最小 Runner HTTP 服务：info/load/unload/run/interrupt。"""

    def __init__(self, tmp_path: Path, model_key: str = "m1", behavior: str = "ok") -> None:
        self.model_key = model_key
        self.behavior = behavior
        self.calls: dict[str, list] = {"load": [], "unload": [], "interrupt": [], "run": []}
        self.events: list[str] = []
        self.on_unload = None
        self.on_load = None
        self.load_status = 200
        self.unload_status = 200
        self.interrupted = threading.Event()
        self.release = threading.Event()
        self.artifact = tmp_path / "out.bin"
        self.artifact.write_bytes(b"image-bytes")
        outer = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.0"

            def log_message(self, *args) -> None:  # 安静
                pass

            def _json(self, payload: dict, status: int = 200) -> None:
                body = json.dumps(payload).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def _body(self) -> dict:
                length = int(self.headers.get("Content-Length") or 0)
                return json.loads(self.rfile.read(length) or b"{}")

            def do_GET(self) -> None:
                if self.path == "/runner/info":
                    self._json({"models": [{"modelKey": outer.model_key}]})
                else:
                    self._json({})

            def do_POST(self) -> None:
                body = self._body()
                if self.path == "/runner/load":
                    outer.calls["load"].append(body)
                    outer.events.append("load")
                    if outer.on_load is not None:
                        outer.on_load()
                    failed = outer.load_status != 200
                    self._json({"error": "oom"} if failed else {}, outer.load_status)
                elif self.path == "/runner/unload":
                    outer.calls["unload"].append(body)
                    outer.events.append("unload")
                    if outer.on_unload is not None:
                        outer.on_unload()
                    self._json(
                        {} if outer.unload_status == 200 else {"error": "x"}, outer.unload_status
                    )
                elif self.path == "/runner/interrupt":
                    outer.calls["interrupt"].append(body)
                    outer.interrupted.set()
                    outer.release.set()
                    self._json({})
                elif self.path == "/runner/run":
                    outer.calls["run"].append(body)
                    self._stream()
                else:
                    self.send_response(404)
                    self.end_headers()

            def _stream(self) -> None:
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()
                self._event("progress", {"progress": 0.5, "step": 1, "totalSteps": 2})
                self._event(
                    "artifact",
                    {"name": "out.bin", "mime": "image/png", "path": str(outer.artifact)},
                )
                if outer.behavior == "drip":
                    for _ in range(100):
                        if outer.interrupted.is_set():
                            return
                        time.sleep(0.05)
                        self._event("progress", {"progress": 0.9})
                if outer.behavior == "hang":
                    outer.release.wait(10)
                if outer.behavior == "crash":
                    self.close_connection = True
                    return
                if outer.behavior == "error":
                    self._event(
                        "error", {"code": "runner_crashed", "retryable": True, "message": "炸了"}
                    )
                    return
                if outer.behavior == "hang":
                    self._event("progress", {"progress": 1.0})
                self._event("done", {})

            def _event(self, kind: str, payload: dict) -> None:
                data = f"event: {kind}\ndata: {json.dumps(payload)}\n\n".encode()
                try:
                    self.wfile.write(data)
                    self.wfile.flush()
                except (BrokenPipeError, ConnectionResetError):
                    self.close_connection = True

        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self.thread.start()

    @property
    def url(self) -> str:
        host, port = self.httpd.server_address[:2]
        return f"http://{host}:{port}"

    def stop(self) -> None:
        self.release.set()
        self.httpd.shutdown()
        self.httpd.server_close()


class FakeControlPlane:
    """httpx.MockTransport 上的控制面替身，记录全部请求。"""

    def __init__(self) -> None:
        self.calls: list[tuple[str, str, bytes]] = []
        self.worker_ids: list[str | None] = []
        self.tokens: list[str | None] = []
        self.poll_jobs: list[dict] = []
        self.poll_empty_after = True
        self.poll_empty_status = 204
        self.poll_empty_count = 0
        self.lease_responses: list[dict] = []
        self.heartbeat_cancels: list[str] = []
        self.fail_status = 200
        self.fail_paths: set[str] = set()
        self.sha_by_name: dict[str, str] = {}
        self.completed: list[dict] = []
        self.complete_statuses: list[int] = []
        self.fail_count = 0
        self.registered = False
        self.unregistered = False
        self.heartbeat_status = 200
        self.register_status = 200
        self.register_response = {
            "protocol": 1,
            "reserveMib": 1000,
            "heartbeatSec": 5,
            "pollHoldSec": 20,
            "leaseSec": 10,
            "leaseTtlSec": 30,
            "idleReleaseSec": 600,
            "sessionToken": "session-token-0001",
        }

    async def handler(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        body = await request.aread()
        self.calls.append((request.method, path, body))
        self.worker_ids.append(request.headers.get("X-Worker-Id"))
        self.tokens.append(request.headers.get("X-Worker-Token"))
        if path.endswith("/workers/register"):
            if self.register_status != 200:
                return httpx.Response(
                    self.register_status,
                    json={"error": {"code": "unauthorized", "message": "nope"}},

                )
            self.registered = True
            return httpx.Response(200, json=self.register_response)
        if path.endswith("/heartbeat"):
            if self.heartbeat_status != 200:
                return httpx.Response(
                    self.heartbeat_status,
                    json={"error": {"code": "unauthorized", "message": "nope"}},

                )
            return httpx.Response(200, json={"cancels": self.heartbeat_cancels, "drain": False})
        if path.endswith("/poll"):
            if self.poll_empty_count:
                self.poll_empty_count -= 1
                return httpx.Response(self.poll_empty_status, json={"cancels": []})
            if self.poll_jobs:
                return httpx.Response(200, json={"job": self.poll_jobs.pop(0), "cancels": []})
            return httpx.Response(204)
        if path.endswith("/lease"):
            resp = self.lease_responses.pop(0) if self.lease_responses else {"cancel": False}
            return httpx.Response(200, json=resp)
        if "/artifacts/" in path:
            name = path.rsplit("/", 1)[-1]
            digest = hashlib.sha256(body).hexdigest()
            self.sha_by_name[name] = digest
            return httpx.Response(200, json={"name": name, "bytes": len(body), "sha256": digest})
        if path.endswith("/complete"):
            if self.complete_statuses:
                status = self.complete_statuses.pop(0)
                if status != 200:
                    return httpx.Response(status, json={"error": {"code": "busy", "message": "x"}})
            self.completed.append(json.loads(body))
            return httpx.Response(200, json={})
        if path.endswith("/unregister"):
            self.unregistered = True
            return httpx.Response(200, json={})
        if path.endswith("/fail"):
            self.fail_count += 1
            return httpx.Response(200, json={})
        if path.endswith("/insufficient"):
            return httpx.Response(200, json={"status": "queued"})
        if path.endswith("/cancelled"):
            return httpx.Response(200, json={})
        return httpx.Response(200, json={})

    def transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self.handler)

    def client(self, token: str = "t0ken") -> ControlPlane:
        return ControlPlane("http://cp.test", token, transport=self.transport())

    def paths(self) -> list[str]:
        return [path for _, path, _ in self.calls]

    def bodies(self, suffix: str) -> list[dict]:
        return [json.loads(body) for _, path, body in self.calls if path.endswith(suffix)]

    def stop_after_job(self) -> None:
        self.poll_jobs.clear()


def make_spec(model_key: str = "m1", **kwargs) -> ModelSpec:
    defaults = {
        "need_mib": 1000,
        "runtime_headroom_mib": 500,
        "load_sec_est": 1,
        "policy": Policy.ON_DEMAND,
    }
    return ModelSpec(model_key=model_key, **{**defaults, **kwargs})


def make_runner_cfg(spec: ModelSpec, reserve_mib: int = 1000):
    from dispatch_worker.runner import RunnerConfig

    return RunnerConfig(
        reserve_mib=reserve_mib,
        gpu_index=0,
        idle_release_sec=600,
        runners={spec.model_key: spec},
    )


def make_job(model_key: str = "m1", **kwargs) -> dict:
    job = {"jobId": "job_abc", "modelKey": model_key, "input": {}, "timeoutSec": 30}
    job.update(kwargs)
    return job


@pytest.fixture
def tmp_artifact(tmp_path: Path) -> Path:
    path = tmp_path / "artifact.bin"
    path.write_bytes(b"x")
    return path


def with_url(spec: ModelSpec, url: str) -> ModelSpec:
    return replace(spec, url=url)

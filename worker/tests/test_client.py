"""控制面客户端：注册、心跳、领单、租约、产物上传、完成、错误处理。"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import httpx
import pytest

from conftest import FakeControlPlane
from dispatch_worker.client import ControlPlaneError, Unauthorized


async def test_register_and_headers():
    cp = FakeControlPlane()
    client = cp.client()
    resp = await client.register({"workerId": "wkr_x"})
    assert resp["protocol"] == 1
    assert cp.calls[0][0] == "POST"
    # 令牌头由 client 注入
    seen = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["token"] = request.headers.get("X-Worker-Token")
        return httpx.Response(200, json={})

    other = httpx.MockTransport(handler)
    c2 = ClientWithTransport("http://x", "abc", other)
    await c2.register({})
    assert seen["token"] == "abc"
    # 注册响应带会话令牌后，后续请求换用它。
    await client.heartbeat("wkr_x", {})
    assert cp.calls[-1][0] == "POST"
    assert cp.tokens[-1] == "session-token-0001"
    await client.close()
    await c2.close()


def ClientWithTransport(base: str, token: str, transport):
    from dispatch_worker.client import ControlPlane

    return ControlPlane(base, token, transport=transport)


async def test_heartbeat_and_poll():
    cp = FakeControlPlane()
    client = cp.client()
    assert (await client.heartbeat("wkr_x", {"state": "ready"}))["cancels"] == []
    assert await client.poll("wkr_x", {}, 1) is None
    cp.poll_jobs.append({"jobId": "job_1", "modelKey": "m1"})
    got = await client.poll("wkr_x", {}, 1)
    assert got["job"]["jobId"] == "job_1"
    assert cp.bodies("/heartbeat")[0] == {"state": "ready"}
    await client.close()


async def test_lease_cancel_and_insufficient():
    cp = FakeControlPlane()
    cp.lease_responses.append({"cancel": True})
    client = cp.client()
    assert (await client.lease("job_1", {"stage": "running"}))["cancel"] is True
    await client.insufficient("job_1", 123, ["m1"])
    body = cp.bodies("/insufficient")[0]
    assert body == {"freeMib": 123, "loadedModels": ["m1"]}
    await client.close()


async def test_upload_streams_and_hashes(tmp_path: Path):
    cp = FakeControlPlane()
    client = cp.client()
    payload = b"abc" * 1000
    path = tmp_path / "out.bin"
    path.write_bytes(payload)
    receipt = await client.upload_artifact("job_1", "out.bin", "image/png", path)
    assert receipt["sha256"] == hashlib.sha256(payload).hexdigest()
    assert receipt["localSha256"] == receipt["sha256"]
    name, mime = receipt["name"], "image/png"
    assert name == "out.bin"
    path2 = tmp_path / "b.bin"
    path2.write_bytes(b"zz")
    await client.upload_artifact("job_1", "b.bin", mime, path2)
    assert any(path.endswith("/artifacts/out.bin") for _, path, _ in cp.calls)
    await client.close()


async def test_worker_id_header_on_job_calls():
    cp = FakeControlPlane()
    client = cp.client()
    client.set_worker_id("wkr_abc")
    await client.lease("job_1", {"stage": "running"})
    await client.complete("job_1", [], {})
    await client.fail("job_1", "runner_crashed", True, "炸")
    await client.insufficient("job_1", 1, [])
    assert set(cp.worker_ids) == {"wkr_abc"}
    await client.close()


async def test_complete_payload():
    cp = FakeControlPlane()
    client = cp.client()
    artifacts = [{"name": "a", "mime": "x", "bytes": 1, "sha256": "s"}]
    await client.complete("job_1", artifacts, {"runMs": 5})
    assert cp.completed[0]["artifacts"][0]["sha256"] == "s"
    await client.close()


async def test_fail_cancelled_unregister():
    cp = FakeControlPlane()
    client = cp.client()
    await client.fail("job_1", "runner_crashed", True, "炸")
    await client.cancelled("job_1", "user")
    await client.unregister("wkr_x")
    assert cp.bodies("/fail")[0] == {
        "code": "runner_crashed",
        "retryable": True,
        "message": "炸",
    }
    assert cp.bodies("/cancelled")[0] == {"reason": "user"}
    assert cp.unregistered is True
    await client.close()


async def test_401_raises_unauthorized():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(401, json={"error": {"code": "unauthorized", "message": "bad token"}})

    client = ClientWithTransport("http://x", "t", httpx.MockTransport(handler))
    with pytest.raises(Unauthorized, match="bad token"):
        await client.register({})
    await client.close()


async def test_4xx_logs_and_raises(caplog):
    def handler(request: httpx.Request) -> httpx.Response:
        err = {"error": {"code": "invalid_request", "message": "字段非法"}}
        return httpx.Response(422, json=err)

    client = ClientWithTransport("http://x", "t", httpx.MockTransport(handler))
    with pytest.raises(ControlPlaneError, match="422"):
        await client.complete("job_1", [], {})
    assert "字段非法" in caplog.text
    await client.close()


async def test_network_error_wrapped():
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused", request=request)

    client = ClientWithTransport("http://x", "t", httpx.MockTransport(handler))
    with pytest.raises(ControlPlaneError, match="网络错误"):
        await client.heartbeat("wkr_x", {})
    await client.close()


async def test_upload_failure_wrapped(tmp_path: Path):
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(413, json={"error": {"code": "too_large", "message": "太大"}})

    client = ClientWithTransport("http://x", "t", httpx.MockTransport(handler))
    path = tmp_path / "a"
    path.write_bytes(b"x")
    with pytest.raises(ControlPlaneError, match="413"):
        await client.upload_artifact("job_1", "a", "x/y", path)
    await client.close()


def test_dumps_canonical():
    from dispatch_worker.client import dumps

    assert json.loads(dumps({"a": 1})) == {"a": 1}
    assert " " not in dumps({"a": 1, "b": 2})

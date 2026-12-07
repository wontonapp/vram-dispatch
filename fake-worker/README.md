# 假 Worker

按 [docs/protocol.md](../docs/protocol.md) 与控制面交互的假 worker，供 CI 和 gen-studio 联调用。
它不需要 GPU，显存占用、任务耗时、失败模式都能用环境变量和管理面控制，但准入、租约、
取消、产物、失败上报等行为和真 worker 一致。

## 环境变量

| 变量 | 默认 | 说明 |
|---|---|---|
| `CONTROL_PLANE_URL` | 无，必填 | 控制面基址，例如 `http://127.0.0.1:3700` |
| `WORKER_TOKEN` | 无，必填 | Worker 令牌，放在 `X-Worker-Token` 头里 |
| `FAKE_NAME` | `fake-1` | worker 名字；worker id 由名字的 sha256 稳定派生，同名即同 id |
| `FAKE_TOTAL_MIB` | `32768` | 上报的显存总量 |
| `FAKE_FREE_MIB` | `30000` | 没有自己模型时的空闲显存；自己加载的模型会从里面扣 |
| `FAKE_EXTERNAL_MIB` | `0` | 上报的外部进程占用，只用于展示 |
| `FAKE_JOB_SEC` | `3` | 每单模拟总耗时，可带小数 |
| `FAKE_FAIL_MODE` | `none` | `none` / `runner_crashed` / `invalid_input` / `oom_input_too_large` |
| `FAKE_FAIL_RATE` | `0` | 每单按该概率额外随机失败（`runner_crashed`），0..1 |
| `FAKE_SEED` | `0` | 随机失败种子，同 seed 序列可复现 |
| `FAKE_ADMIN_PORT` | `3719` | 管理面端口；`0` 让系统分配 |
| `FAKE_ADMIN_HOST` | `127.0.0.1` | 管理面绑定地址；容器里要发布端口时用 `0.0.0.0` |
| `FAKE_MODELS` | `[{"modelKey":"fake-image","needMib":23500,"policy":"on_demand"}]` | 模型 JSON 数组，字段同注册协议 |
| `FAKE_LOG_LEVEL` | `INFO` | 日志级别 |

拼错变量名会静默按默认值跑；必填项缺失或取值非法时启动直接打印原因并以 1 退出。

`reserveMib` 来自控制面注册响应（缺省 2048），`runtimeHeadroomMib` 缺省 1500。
准入规则：`free >= needMib + reserve`（模型已加载时是 `headroom + reserve`），
不够就腾空自己空闲的模型再算，仍不够就报 `insufficient` 回队，绝不硬起。

## 裸机运行

需要 Python 3.11+。

```bash
cd fake-worker
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt pytest ruff
export CONTROL_PLANE_URL=http://127.0.0.1:3700
export WORKER_TOKEN=dev-worker-token
export FAKE_NAME=fake-1
.venv/bin/python fake_worker.py
```

## Docker Compose 起两个假 worker

管理面只绑容器内的 `127.0.0.1`，所以两个 worker 都用 host 网络、各占一个管理端口。
控制面也在本机时这样最省事（Docker Desktop 上同样成立，端口都落在宿主机）。

```yaml
services:
  fake-a:
    build: ./fake-worker
    network_mode: host
    environment:
      CONTROL_PLANE_URL: http://127.0.0.1:3700
      WORKER_TOKEN: dev-worker-token
      FAKE_NAME: fake-a
      FAKE_ADMIN_PORT: "3719"
  fake-b:
    build: ./fake-worker
    network_mode: host
    environment:
      CONTROL_PLANE_URL: http://127.0.0.1:3700
      WORKER_TOKEN: dev-worker-token
      FAKE_NAME: fake-b
      FAKE_ADMIN_PORT: "3720"
      FAKE_FREE_MIB: "12000"
```

两个进程/容器各自派生 id、各自一个管理端口，互不干扰。多开时记得改 `FAKE_NAME`
和 `FAKE_ADMIN_PORT`，否则后起的进程会因端口占用退出。

## 管理面

全部只读本机。返回 JSON，出错时 `{"error":"原因"}` 且 HTTP 400。

```bash
# 当前状态：显存、已加载模型、卸载记录、当前任务、上次结果、失败配置
curl -s http://127.0.0.1:3719/admin/state

# 改配置，改完下一次心跳/准入立即生效
curl -s -X POST http://127.0.0.1:3719/admin/config \
  -H 'Content-Type: application/json' \
  -d '{"freeMib":9000,"externalMib":6000,"jobSec":1.5}'
# 可改字段：freeMib externalMib totalMib jobSec failMode failRate seed

# 模拟宕机：停心跳和长轮询、不再领单（在跑的任务继续发完租约）
curl -s -X POST http://127.0.0.1:3719/admin/crash

# 恢复心跳和轮询
curl -s -X POST http://127.0.0.1:3719/admin/recover

# 让下一单在运行中报 vram_preempted（OOM）
curl -s -X POST http://127.0.0.1:3719/admin/oom
```

## gen-studio 联调

1. 按上面的方式起假 worker，把它注册到 gen-studio 用的控制面。
2. gen-studio 正常提交任务即可，`modelKey` 用 `fake-image`（或 `FAKE_MODELS` 里配的名字）。
3. 任务会按 `FAKE_JOB_SEC` 分 10 步上报进度，结束时产出 `fake-<jobId>.txt` 并 complete；
   产物内容是任务 id、worker 名和 input，方便断言下载链路。
4. 要演示排队和显存不足，用 `POST /admin/config` 把 `freeMib` 调到低于
   `needMib + reserve`，再调高恢复。
5. 要演示失败与重试，用 `FAKE_FAIL_MODE` 或管理面 `oom`。

## CI 用法

```bash
cd fake-worker
.venv/bin/pytest -q
.venv/bin/ruff check .
```

测试自带 threading HTTP 假控制面，不需要控制面和 GPU，覆盖注册、心跳、进度、
产物上传与 complete 一致、两种取消入口、三种失败模式、显存不足和 crash/recover。
用例通过 `Settings.from_env` 注入环境，按需把 `FAKE_JOB_SEC` 调到 0.3 秒左右。

联调流水线常用配置：

- 正常路径：默认值 + `FAKE_JOB_SEC=0.5`。
- 显存不足：`FAKE_FREE_MIB=9000`，断言控制面收到 `/insufficient`。
- 固定失败：`FAKE_FAIL_MODE=runner_crashed` 或 `invalid_input`。
- 随机失败可复现：`FAKE_FAIL_RATE=0.5` 且固定 `FAKE_SEED`。

## 已知边界

- 与真 worker 一样，单进程同时只跑一个任务。
- 显存只记账，不实际分配；模型加载固定模拟 100 毫秒。
- 管理面无鉴权，只靠 `127.0.0.1` 绑定保护。
- SIGTERM/SIGINT 会停止循环并 `unregister`，控制面按 `worker_lost` 处理未完成任务。
- 所有任务级内部请求自动带 `X-Worker-Token` 和 `X-Worker-Id` 头；轮询响应里
  `cancels` 若正好是刚领到的那单，按旧执行取消处理，不会误杀新执行。

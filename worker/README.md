# dispatch-worker

vram-dispatch 的 GPU 端 worker：向控制面注册、长轮询领单、按真实显存准入，只在本机显存够的时候拉起 Model Runner。它不信任控制面的预判，也不强行加载模型。

## 环境要求

- Linux + NVIDIA 驱动（NVML 可用，`nvidia-smi` 正常）
- Python 3.11+
- Runner 清单里的模型进程或镜像已就绪
- 与控制面网络互通，`WORKER_TOKEN` 由控制面管理员下发

## 安装

```bash
python3 -m venv .venv
.venv/bin/pip install -e .
cp config.example.yaml runners.yaml   # 按机器改写
```

## 必填环境变量

| 变量 | 说明 |
|---|---|
| `CONTROL_PLANE_URL` | 控制面基址，如 `http://control.example.com:3700` |
| `WORKER_TOKEN` | Worker 鉴权令牌（`X-Worker-Token`） |
| `RUNNERS_CONFIG` | 本机模型清单 YAML 路径 |

可选：`ARTIFACT_ROOTS`（产物白名单根目录，`:` 分隔，默认 `/tmp:/var/tmp`；Runner 报的路径解析后必须落在里面）、`WORKER_ID`（缺省生成 `wkr_` + 24 位 base36 并持久化到 `WORKER_ID_FILE`，默认 `/var/lib/vram-dispatch/worker-id`，目录不可写时退到 `~/.local/state/vram-dispatch/worker-id`）、`WORKER_NAME`（默认主机名）、`LOADING_TIMEOUT_SEC`（默认 300）、`LOG_LEVEL`。

缺必填项启动即报错并以 1 退出。

## 启动

```bash
cd worker
CONTROL_PLANE_URL=http://control.example.com:3700 \
WORKER_TOKEN=... \
RUNNERS_CONFIG=/etc/vram-dispatch/runners.yaml \
.venv/bin/python -m dispatch_worker
```

先校验配置可跑：`.venv/bin/python -m dispatch_worker --check-config`。

SIGTERM/SIGINT：停止领单、心跳报 `draining`、杀掉自己拉起的 Runner、注销；20 秒没结束就强退。

启动时（登记前）先清理上一轮遗留的 Runner：按状态目录里的 pid/cid 文件杀掉对得上的进程组、`docker rm -f` 遗留容器，再把清单里的模型都卸一遍。worker 被 `kill -9` 后也不会留下两份模型占显存。

## roster（runners.yaml）

```yaml
reserveMib: 2048        # 替同卡其他进程留的显存，准入时 free 必须 ≥ need + reserve
gpuIndex: 0
idleReleaseSec: 600     # on_demand 模型空闲多久卸
runners:
  - modelKey: minimax-h3-image
    url: http://127.0.0.1:8188      # 已在跑就直接写 url
    needMib: 23500
    runtimeHeadroomMib: 1500
    loadSecEst: 45
    policy: on_demand               # on_demand | resident | ephemeral
    healthSec: 120
  - modelKey: sdxl-turbo
    command: ["docker", "run", "--rm", "--gpus", "all", "-p", "127.0.0.1:{port}:8188", "comfyui:latest"]
    needMib: 9000
    policy: ephemeral
```

规则：

- `url` 与 `command` 至少写一个；只有 `command` 时命令里必须有 `{port}`，worker 会换成空闲端口。
- 两者都写时先探活，探不到才按 `command` 拉起。健康检查等 `/runner/info` 返回该模型，最多 `healthSec` 秒。
- `ephemeral` 跑完立即卸；`resident` 不因空闲卸，但外部占显存时让路；`on_demand` 空闲 `idleReleaseSec` 后卸。
- 同一次只跑一个任务，有任务时不卸正在用的模型。

## GPU 直通（宿主 Docker 部署）

worker 自身通常跑在容器里，需要能看到卡、能启动 Runner 容器：

```bash
docker run -d --name dispatch-worker \
  --gpus all \
  --ipc=host \
  -e NVIDIA_DRIVER_CAPABILITIES=all \
  -e CONTROL_PLANE_URL=http://control.example.com:3700 \
  -e WORKER_TOKEN=... \
  -e RUNNERS_CONFIG=/etc/vram-dispatch/runners.yaml \
  -v /etc/vram-dispatch:/etc/vram-dispatch:ro \
  -v vram-dispatch-state:/var/lib/vram-dispatch \
  -v /var/run/docker.sock:/var/run/docker.sock \
  dispatch-worker:latest
```

- 宿主安装 nvidia-container-toolkit 并配置 Docker runtime；`--gpus all` 由 toolkit 注入驱动库。
- Runner 容器同样要带 `--gpus all`（示例清单里有）。
- 挂载 `/var/run/docker.sock` 让 worker 用宿主的 `docker` CLI 起 Runner；容器 Runner 不是 worker 子进程，显存归类靠加载前后差值兜底。
- Runner 容器报的产物是它容器里的绝对路径；worker 容器要读得到，得把 Runner 的产物目录以同一路径挂进 worker（只读即可），否则 `artifact_missing`。
- 状态目录挂卷，保证 `WORKER_ID` 跨重启不变。

systemd 部署则直接把 `config.example.yaml` 放到 `/etc/vram-dispatch/runners.yaml`，用 `Environment=` 给变量，`User=` 用能访问 GPU 和 docker socket 的账号。

## 显存语义

每 2 秒采样一次，写入心跳和租约：

- `managed`：自己拉起的 Runner 进程树（容器场景用加载前后 used 差值估算兜底），两法取大；
- `external`：同卡其他进程，`max(0, used - managed)`；
- `free`：真实 `total - used`。

准入只认 `free`；加载后实测超过 `needMib + runtimeHeadroomMib` 会卸载并报 `vram_preempted`。

## 测试

```bash
python3 -m venv .venv && .venv/bin/pip install -e '.[dev]'
.venv/bin/pytest -q
.venv/bin/ruff check .
```

测试全用假实现（假 NVML、threading HTTP Runner、httpx.MockTransport 控制面），无卡可跑。

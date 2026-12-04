# Kubernetes 原生边车放行时序演练台

发布组上线前的时序确认工具：用 **Flask + 本地真实子进程** 演练两组 Pod，每组包含
**常驻 init 边车（native sidecar，对应 `restartPolicy: Always` 的 init 容器）→ 普通 init → 主进程**，
把「当前边车实例的启动探针何时放行后续容器」「旧进程迟到探针能否误放行」
「边车重启会不会让已完成的 init 重跑」「两组共享探针并发上限如何排队」这些时序问题
变成可操作、可观测、可自动断言的演练。

页面为中文控制台，每 0.7s 增量轮询；后端引擎为纯标准库实现（Flask 只做 HTTP/页面），
三个容器角色都是独立 Python 子进程，探针是对边车真实 HTTP 端点的并发调用。

---

## 1. 需求与实现对照

| 需求 | 实现 | 验证 |
| --- | --- | --- |
| Flask 时序演练页 | `app/server.py` + `app/static/`（原生 JS，无外部 CDN 依赖） | HTTP 200、jsdom 真实加载交互 17 项断言通过 |
| 两组 Pod，各有常驻 init 边车、普通 init、主进程 | `sim/containers/sidecar.py`、`init_job.py`、`main_app.py`，由 `sim/engine.py` 以独立进程组拉起 | API 状态含真实 PID/日志；自测断言 `poll() is None` |
| 当前边车实例启动探针通过后才启动普通 init | 探针结果带 `generation + instance_id` 代次；只有**当前代次**探针 `200 + ready` 才 `gate.open`，进度线程等待闸门后才拉起 init | 场景 2/3 全部断言 |
| 旧进程的迟到探针结果不能放行 | 重启瞬间切换当前代次指针；旧探针完成时一律判 `stale` 丢弃（即使收到的是 HTTP 200 成功响应） | 场景 2 关键断言：旧 gen1 探针 `http_ok=True, observed_ready=True` 仍 `verdict=stale`，A 最终由 gen2 放行 |
| 普通 init 成功后才启动主进程 | 引擎 `proc.wait()` 等 init 退出码 0 才启动 `main_app.py`；init 失败则不启动主进程并报 error | 场景 2/3 链路断言 |
| 边车重启不能让已完成的 init 重跑 | init 成功是锁存状态；重启流程只重建边车与探针循环，不触碰 init/main；`init_run_count` 恒为 1，PID 历史只有一个 | 场景 3：重启后 `run_count=1`、`init_pid_history=[初始pid]`、主进程 PID 不变且心跳继续 |
| 两组共用可设的并发探针上限 | `ProbePool`（条件变量 + 槽位集合），`POST /api/config` 可运行时改上限并立即唤醒排队者 | 场景 1 池单测；场景 2 cap=1 全程采样 `max_active<=1`、槽位区间无重叠 |
| 仍在等待的探针继续占位，有空位时正常组可继续探测 | 槽位在探针获取后持有到 HTTP 探测（含边车慢响应）结束；池满时新探针在池外 `waiting` 排队；释放即 `notify_all` | 场景 2：A 旧慢探针跨重启占着唯一槽位，B 排队；旧探针释放后 B 立即探测并**先于 A 完成 init**（B 等待 6.4s vs A 9.7s） |
| 网页可重启边车，让旧探针等到重启后再返回 | 卡片「重启 A/B 边车」按钮 → `POST /api/groups/<g>/restart-sidecar`；边车收到 SIGTERM 后 drain 在途慢请求再退出，旧探针确实在重启动作之后才返回成功 | 手工脚本验证 + 场景 2 + HTTP 冒烟 + jsdom 点击均验证 |
| 查实际启动顺序、探针次数、各组等到普通 init 启动的时间 | 卡片步骤条（相对组开始的秒数）、探针明细表（代次/排队/在途/HTTP/判定）、五类计数、全局事件流；API `groups[].order / stats / probes / init.wait_to_start_seconds` | 页面与 `docs/*.txt` 实测输出 |
| 用 Docker Compose 启动 | `Dockerfile`（python:3.11-slim）+ `docker-compose.yml`（端口 8000、healthcheck、`init: true`） | YAML/ Dockerfile 静态校验通过；同入口 `python app/server.py` 已在本机端到端验证（本沙箱无 Docker 守护进程，见第 7 节） |

---

## 2. 快速开始

### 方式 A：Docker Compose（交付推荐）

```bash
# 在项目根目录（含 docker-compose.yml）
docker compose up --build
# 浏览器打开
http://localhost:8000
```

容器内监听 `0.0.0.0:8000` 并映射到宿主机 8000；Compose 内置 healthcheck
（`/api/health`）。演练产生的子进程都在同一容器内、以独立进程组运行，
不需要 docker socket 或特权。停止：`docker compose down`（SIGTERM 会触发
应用的清理钩子，回收全部演练子进程）。

> 若 8000 端口被占用，可改 `docker-compose.yml` 的端口映射，或
> `PORT=8001 docker compose up --build`（容器内仍读 `PORT` 环境变量）。

### 方式 B：本机直接运行（开发/验证）

需要 Python 3.11+ 与 Flask（引擎本身只用标准库）：

```bash
python3 -m pip install -r requirements.txt   # 或 pip install --user -r requirements.txt
./run_local.sh                               # 等价于 python3 app/server.py
# 打开 http://localhost:8000
```

---

## 3. 页面操作与推荐演练脚本

页面分四块：

1. **参数与控制**：共享并发探针上限（1–8）、探针慢响应耗时、探针派发间隔、
   边车就绪耗时、普通 init 耗时；「应用参数」即时生效（上限立即生效，
   时序参数对新探针/新边车代次生效）。提供「标准参数」「迟到探针参数」预设。
2. **共享探针并发池**：槽位可视化（青色=在途占槽、琥珀虚线=排队、暗色=空位），
   并显示 `上限/在途/排队/空位`。
3. **两组 Pod 卡片**：阶段徽标、五步启动顺序（带相对秒数）、
   **「等到普通 init 启动的时间」** 高亮指标、探针计数 chips、
   最近 12 条探针明细、边车/主进程真实 stdout 日志、「重启边车」按钮。
4. **全局时序事件流**：每条事件带引擎基准相对秒（`+x.xxs`）、墙钟、组标签、
   级别配色；紫色为迟到丢弃、绿色为闸门放行。

### 必跑的两个演练

**① 迟到探针 + 边车重启（最关键）**

- 点「迟到探针参数（cap=1 / 3.2s）」→「▶ 开始演练（两组）」；
- 约 1 秒后（A 的第一次慢探针仍在途、B 正在池外排队）点 A 卡片的
  「🔄 重启 A 边车」；
- 或直接点「🎬 一键编排：迟到探针 + 重启 A」，后端会自动套用预设、重置、
  启动两组并在 1.6s 后自动重启 A。

预期现象（本次实测，延迟参数 3.2s）：

- A gen1 探针 `#1` 发出后真实挂在边车慢响应上，持有唯一槽位；
- 重启后 A 代次切到 gen2；旧 gen1 探针在约 3.2s 后返回 **HTTP 200 / ready=true**，
  事件流出现紫色 `probe.stale`：「旧边车 gen1 的迟到探针……结果丢弃，闸门保持关闭」；
- 旧探针释放槽位前，B 的探针一直排队；槽位释放后 B 的 gen1 探针通过，
  B 先启动普通 init（实测 `B 等到 init = 6.40s`）；
- A 的 gen2 探针排队+探测后才放行（实测 `A 等到 init = 9.71s`），
  A 的 init `run_count=1`，主进程随后启动。

**② init 完成后边车重启（锁存验证）**

- 用标准参数开始，等两组主进程心跳出现；
- 点任一卡片「重启边车」（可连续重启）；
- 预期：边车 generation 递增、PID 变化、新代次探针重新通过并计入次数；
  但普通 init 始终「第 1 次」、主进程 PID 不变、心跳日志连续增长。

**③ 并发上限调整**

- 开始前把上限设为 1 并使用较长探针延迟，可看到两组探针严格串行、
  池面板出现排队槽；演练中把上限调到 2，排队探针立即获得空位
  （引擎单测覆盖该动态行为）。

---

## 4. HTTP API

所有接口返回 JSON；`GET /api/state?since=<事件id>` 返回完整快照
（`config/pool/groups`）加 `id > since` 的增量事件。

| 方法与路径 | 作用 |
| --- | --- |
| `GET /` | 演练页面 |
| `GET /api/health` | 健康检查 |
| `GET /api/state?since=0` | 全量状态 + 增量事件 |
| `POST /api/config` | 更新参数，body 为任意子集：`probe_concurrency, probe_interval, probe_latency, sidecar_ready_delay, init_duration`（自动夹紧到合法区间） |
| `POST /api/start` | 启动两组（已在跑时 409） |
| `POST /api/groups/<A\|B>/start` | 启动单组 |
| `POST /api/groups/<A\|B>/restart-sidecar` | 异步重启该组边车，立即返回新旧 generation |
| `POST /api/reset` | 回收全部子进程、清空组状态与探针记录（保留配置与事件历史） |
| `POST /api/scenario/late-probe` | 一键编排迟到场景，可选 `{"restart_delay": 1.6}` |

`groups[].order` 是关键启动顺序（含相对组开始的秒数与明细）；
`groups[].probes[]` 每条探针含 `epoch/instance_id/queue_ms/run_ms/http_status/
observed_instance/verdict`（`accepted | failed | stale | null=在途`）；
`groups[].stats` 为 `dispatched/completed/success/failed/stale/in_flight`。

---

## 5. 目录结构

```
.
├── app/
│   ├── __init__.py
│   ├── server.py            # Flask 路由、引擎单例、SIGTERM 清理
│   └── static/
│       ├── index.html       # 演练页结构
│       ├── styles.css       # 深色运维控制台样式（响应式）
│       └── app.js           # 轮询、渲染、事件委托、操作按钮
├── sim/
│   ├── __init__.py
│   ├── engine.py            # DrillEngine / ProbePool / 状态机 / 子进程管理 / 事件流
│   └── containers/
│       ├── sidecar.py      # 常驻 init 边车子进程（HTTP 探针端点 + 慢响应 + 优雅排空）
│       ├── init_job.py      # 普通 init 子进程（分步骤工作后 exit 0）
│       └── main_app.py     # 主进程子进程（启动横幅 + 周期心跳）
├── scripts/
│   ├── selftest.py          # 引擎级场景自测（49 项断言，含真实子进程时序）
│   └── api_smoke.py         # 对运行中 Flask 服务的 HTTP 全场景冒烟（17 项断言）
├── docs/
│   ├── selftest-latest.txt  # 最近一次 selftest 完整输出（49/49）
│   ├── api-smoke-latest.txt # 最近一次 HTTP 冒烟输出（17/17）
│   └── ui-dom-check.txt     # jsdom 真实加载页面的交互校验输出（17/17）
├── Dockerfile
├── docker-compose.yml
├── .dockerignore
├── requirements.txt         # Flask==3.1.3
├── run_local.sh
└── README.md
```

---

## 6. 自测与实测结果

在交付沙箱（Python 3.11.2、Linux、Flask 3.1.3 用户态安装、Node 22 用于 DOM 校验）
实际执行：

```bash
python3 scripts/selftest.py        # 引擎级：3 个场景，49 项断言全部通过
python3 app/server.py &            # 启动 Flask
python3 scripts/api_smoke.py       # HTTP 级：17 项断言全部通过
node /tmp/ui_dom_check.mjs         # jsdom 加载真实页面并点击编排/重启：17 项全部通过、0 脚本错误
```

关键实测证据（完整输出见 `docs/`）：

- **迟到成功探针被栅栏丢弃**：`A 探针#1 gen1 → HTTP 200 ready=true，耗时 3201.9ms，
  verdict=stale`；重启发生在该探针返回之前；A 闸门最终由 `gen2 探针#2` 打开。
- **并发池与排队**：cap=1 采样期 `max_active=1`；所有探针槽位区间无重叠；
  B 首探针在 A 占槽期间 `slot_at=None`、池 `waiting=1`，A 旧探针释放后 B 获得槽位。
- **正常组先行**：同一编排中 `B 等到普通 init = 6.004s`（引擎自测，latency 3.0）/
  `6.404s`（HTTP 冒烟，latency 3.2），`A = 9.114s / 9.712s`，且断言
  `B.init_started < A.init_started`。
- **重启不重跑 init、不换主进程**：场景 3 与 HTTP 冒烟中，边车 gen1→gen2（HTTP 冒烟还
  手动再重启到 gen3）后 `init.run_count=1`、`init_pid_history` 仅初始 PID、
  主进程 PID 不变且心跳日志持续增长。
- **清理**：`POST /api/reset` 与进程 SIGTERM 钩子会回收全部子进程组，
  重置后 18081/18082 端口确认关闭。
- 边车脚本单独手工验证：SIGTERM 时若有在途慢探针，边车 drain 至其响应完成才退出
  （rc=0），迟到的 `curl` 确实在信号之后收到 HTTP 200。

---

## 7. 实现边界与待补事项（如实说明）

**已实现且实测**：题目要求的全部功能链路、两个必跑竞态、并发上限共享与动态调整、
页面可视化与 API、Docker Compose 交付文件、自动化自测与实测记录。

**本环境未能执行 / 建议在交付环境补做**：

1. **Docker 构建未在本沙箱实跑**：该沙箱没有 `docker`/`dockerd`/docker socket，
   且当前用户无 sudo；因此 `docker compose up --build` 尚未在此机器上实际执行。
   已做的替代验证：`docker-compose.yml` 通过 YAML 解析与字段核对、`Dockerfile`
   基础镜像/启动命令/healthcheck 核对、`requirements.txt` 中 Flask 3.1.3 在本机
   从 PyPI 安装成功、容器入口命令 `python app/server.py` 已用同一 Python 版本
   端到端跑通（HTTP 冒烟 + DOM 校验均针对该入口）。请在有 Docker 的发布环境
   执行一次 `docker compose up --build` 做最终验收。
2. 前端用 700ms 轮询而非 SSE/WebSocket；演练规模为单实例两组、固定本地端口
   18081/18082，未做并发多会话隔离与鉴权（定位为发布组内网演练工具）。
3. Flask 内置开发服务器适合演练；若要长期常驻可换 `gunicorn`（加进
   `requirements.txt` 并改 CMD 即可，引擎与 Flask 路由无需改动）。
4. 演练中的探针延迟/就绪时间是**受控模型参数**：探针检查本身是对真实边车 HTTP
   端点的真实并发调用，慢响应与优雅排空也是真实进程行为；但编排器（本 Flask
   进程）扮演 kubelet/发布闸门，与真实 kubelet 对 native sidecar 的启动探针语义
   若要做严格对照，可后续接 kind/minikube 跑真实 Pod 做交叉验证。
5. 未做浏览器像素级截图（环境无 Chromium）；已用 jsdom 执行真实 `app.js`
   完成渲染与点击链路校验，CSS 为标准响应式布局，建议人工打开页面过一眼视觉。

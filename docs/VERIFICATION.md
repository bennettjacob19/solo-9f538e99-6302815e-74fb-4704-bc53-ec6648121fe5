# 交付前核对报告（VERIFICATION）

核对时间：2026-12-04 · 环境：Linux 7.0 / Python 3.11.2 / Flask 3.1.3 / Node 22.23.4
（沙箱内无 docker CLI 与 dockerd、当前用户无 sudo）

## 1. 改动清单（全部为新增文件）

```
app/__init__.py
app/server.py                 Flask 路由 + 引擎单例 + SIGTERM/atexit 清理
app/static/index.html         演练页
app/static/styles.css         样式
app/static/app.js             轮询/渲染/交互
sim/__init__.py
sim/engine.py                 引擎：配置、ProbePool、GroupRuntime、状态机、事件流
sim/containers/sidecar.py     边车子进程（HTTP /info 即时、/healthz 慢响应、SIGTERM drain）
sim/containers/init_job.py    普通 init 子进程
sim/containers/main_app.py    主进程子进程
scripts/selftest.py           引擎级 49 项断言
scripts/api_smoke.py          HTTP 级 17 项断言
scripts/../run_local.sh
Dockerfile
docker-compose.yml
.dockerignore
.gitignore
requirements.txt
README.md
docs/selftest-latest.txt      selftest 完整输出（PASS=49 FAIL=0）
docs/api-smoke-latest.txt     HTTP 冒烟完整输出（PASS=17 FAIL=0）
docs/ui-dom-check.txt         jsdom 页面交互校验输出（ALL OK，0 脚本错误）
```

## 2. 已执行的核对

| 检查 | 命令 | 结果 |
| --- | --- | --- |
| 全部 Python 字节码编译 | `python3 -m py_compile app/server.py sim/engine.py sim/containers/*.py scripts/*.py` | OK |
| 前端 JS 语法 | `node --check app/static/app.js` | OK |
| Compose YAML / Dockerfile | `yaml.safe_load(docker-compose.yml)` + Dockerfile 关键行断言 | OK（services=sidecar-timing-drill，端口 8000:8000，CMD 正确） |
| 边车进程行为手工验证 | 启动 sidecar：`/info` 1.5ms 200；`/healthz` 延迟 1.001s；在途时 SIGTERM，drain 后迟到 curl 收到 200，进程 rc=0 退出 | 符合预期 |
| 引擎场景自测 | `python3 scripts/selftest.py` | **PASS=49 / FAIL=0**（见 selftest-latest.txt） |
| Flask 实跑 + HTTP 全场景 | 后台 `python3 app/server.py` 后 `python3 scripts/api_smoke.py` | **PASS=17 / FAIL=0**（见 api-smoke-latest.txt） |
| 真实页面 DOM/交互 | jsdom 加载 `http://127.0.0.1:8000/` 执行 app.js，点击「一键编排」与 A 重启按钮 | **17/17 ALL OK，捕获 JS 错误 0 条**（见 ui-dom-check.txt） |
| 进程/端口清理 | reset + SIGTERM 后 `pgrep`/`ss`/curl 复核 | 无残留演练进程，8000/18081/18082 均关闭 |

## 3. 两个必跑竞态的实测结论

### 迟到探针 + 边车重启（cap=1，探针延迟 3.0/3.2s）

- A 组 gen1 首探针在边车端真实睡眠 3.0–3.2s，全程持有唯一并发槽；
- 重启在探针返回前发起，代次指针 gen1→gen2 立即切换；
- 旧探针最终返回 **HTTP 200 + ready=true（迟到成功）**，引擎判定 `verdict=stale`、
  `stats.stale=1`，闸门未被其打开；
- A 闸门由 gen2 探针通过后打开；B 组探针在池外排队（`pool.waiting=1, slot_at=None`），
  旧槽释放后 B 获得槽位并先完成 init：
  - 引擎自测：B 等到 init **6.004s**，A **9.114s**，断言 `B.init_started < A.init_started`；
  - HTTP 冒烟：B **6.404s**，A **9.712s**。
- 全程池在途数采样最大值 = 1；所有探针槽位区间两两不重叠。

### init 完成后重启边车

- 边车 gen1→gen2（HTTP 冒烟中再手动 →gen3），PID 均变化、新代次探针重新 accepted；
- `init.run_count` 始终 = 1，`init.pid_history` 只有最初 PID；
- 主进程 PID 不变且 `main.logs` 心跳在重启期间继续增长；
- 快速参数下重启时无在途探针，`stale=0`（栅栏的 stale 路径由场景 2 专门覆盖）。

## 4. 未在本环境完成的事项

- 本沙箱无 Docker 守护进程/CLI 且无 root/sudo，**未实际执行 `docker compose up --build`**；
  已用 YAML 解析、Dockerfile 审查、依赖实际安装（Flask 3.1.3）和同入口本机端到端运行
  （HTTP 冒烟 + DOM 校验）替代验证。请在交付环境执行 `docker compose up --build` 终验。
- 无浏览器，未做像素级截图；jsdom 已覆盖真实脚本执行与点击链路。
- 未提交 git commit（按约定仅在用户要求时提交）；工作区为全部新增文件，`git status` 可见。

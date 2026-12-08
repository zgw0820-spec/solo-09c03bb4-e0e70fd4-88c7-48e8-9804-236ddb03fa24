# 维修值班台 · FastAPI SIP/UDP 双分机试拨 + 多路并发共享调度演示

给维修值班台用的信令试拨演示，两条主线：

1. **双分机试拨**：FastAPI 页面作为 SIP/UDP 主叫（UAC），按“先拨 1001、补拨 1002”
   策略呼叫两部模拟分机；首个接听应答决定接通哪一路，落选路按 SIP 规则 CANCEL 或
   ACK+BYE。
2. **多路并发试拨（本次新增）**：选一种分机模式，同时向一号分机发起 **2~20 路**真实
   SIP/UDP 试拨，可指定其中几路**提前撤销**；页面展示**各路最终应答的实际发出时刻**
   与**分机等待线程峰值**——验证模拟分机在多通电话同时振铃时**共用一套调度**，
   等待线程数不随在途来电数增长（恒为 1 个调度线程）。

Docker Compose 一键启动 **网页 + 两部可配置行为的模拟分机**，页面可实时查看本端与
每部分机“实收/实发”的完整 SIP 报文。

> 范围：**仅信令演示**。INVITE/200/ACK/CANCEL/BYE 全流程真实走 UDP，但不协商、
> 不传输任何 RTP/媒体（报文不带 SDP）。

---

## 1. 需求与实现对照

| 需求 | 实现 |
| --- | --- |
| FastAPI 试拨页 | `web/app/main.py` + `web/app/static/`（原生 JS，无构建步骤） |
| SIP/UDP 呼叫两部分机 | 自研最小 SIP 栈 `sipkit/sipmsg.py` + `web/app/sip_endpoint.py`（asyncio UDP） |
| 先拨第一部，未接通时在设定补拨时点拨第二部 | `DialManager._second_dial_timer`：首拨 A(1001) 后按 `second_dial_delay` 定时拨 B(1002)；A 提前拒接则立即提前补拨 |
| 一路拒接，另一路仍可接听 | 两路独立 `Leg` 状态机；任一路终态失败不影响另一路；A 拒接触发提前补拨 B |
| 总时限内首个接听应答决定接通哪部 | `_on_answer` 在会话 `running` 且 `winner_slot is None` 时决胜，置 `connected` 并记录赢家 |
| 撤销仍在振铃的一路 | 对 INVITE 未终态的落败路发 `CANCEL`（复用 INVITE 顶层 Via branch、同 CSeq 号、方法改 CANCEL） |
| 每份接听应答都回 ACK | 每个 200 OK（含重复/迟到）都发 ACK；2xx 的 ACK 用新 Via branch、送往 200 的 Contact |
| 同一落选对话只发起一次 BYE | `Leg.bye_sent` 标志 + `_send_bye` 幂等守卫；已接听的落选路 ACK 后仅 BYE 一次 |
| 两路拒接或总时限无人接听 → 未接通 | 双拒即时 `no_answer_both_rejected`；总时限 `no_answer_timeout` 并撤销在途路 |
| 迟到接听仍按落选处理 | 收信 worker 常驻、Call-ID 全局索引；会话结束后的 200 仍 ACK + 唯一 BYE，并记 `late_answer` 事件 |
| **多路同时振铃共用调度，等待线程数不随在途来电增长** | 分机改为**单调度线程** `SharedScheduler`（最小堆 + Condition）：所有“到点应答/拒接/兜底”任务挂在同一个堆上，工作线程总是只等到期最近的一项；不再为每路呼叫创建等待线程。指标见分机 `GET /state` 的 `scheduler`（`waiting_threads_now/peak`、`timers_pending/peak`、`tasks_executed`） |
| **保留原有试拨模式，各通仍按自己的时点应答** | 六种模式（auto/delay_answer/reject/ring/answer_after_cancel/race_answer）语义不变，每路 INVITE 到达时按当前配置在共享调度器上注册**各自**的到期任务 |
| **同一 INVITE 重传：重发最近一次应答，原计时照常** | `on_invite` 命中已有 Call-ID 时重发 `last_response`（100/180/终态），不新建呼叫、不触碰调度堆；场景 11-A 实测重传后 200 仍在首个 INVITE 的原定时点发出 |
| **延迟接听在接听前收到 CANCEL → 487，原定时点不再发 200** | CANCEL 到达即惰性取消该路在调度器上的任务并发送 487；`CallState.final_sent` + 每路锁保证终态只发一次，原定时任务即使弹出也不再发 200（场景 9、11-B 实测） |
| **撤销后接听：按首次 CANCEL 时刻起算延时，随后回 200** | `answer_after_cancel`：首次 CANCEL 时刻记录 `first_cancel_epoch`，立即以 `late_delay` 注册迟到 200 任务；重复 CANCEL 只回 200(CANCEL) 不重排（场景 10、11-C 实测偏差 ≤1ms 级） |
| **网页选一种分机模式，同时向一号分机发起 2~20 路真实 SIP/UDP 试拨，可指定几路提前撤销** | 页面“多路并发试拨”面板 + `POST /api/bursts`（`count` 2~20、`cancel_count`、`cancel_delay`、单一 `behavior`）；`BurstManager` 一次性发出 N 路 INVITE（各自独立 Call-ID/Via branch），前 K 路在 `cancel_delay` 时收到 CANCEL |
| **页面显示各路最终应答的实际发出时刻和分机等待线程峰值** | 分机 `GET /calls` 记录每路 `final_code`/`final_sent_epoch`（实际发出时刻）；Web 侧周期抓取并与本端会话按 Call-ID 合并，结果表展示“终态实际发出时刻（分机，HH:MM:SS.mmm + 相对秒）”；指标卡展示等待线程峰值/当前、在途定时器峰值/当前、已执行任务数 |
| Docker Compose 启动网页与两部模拟分机 | `docker-compose.yml` 三个服务 `web`/`ext1`/`ext2`，均带 healthcheck（本次改动无需新增服务/端口） |
| 分机可拒接/延迟接听/撤销后应答 | `ext/sim_extension.py` 六种模式，HTTP `/mode` 热配置 |
| 查看各分机实收信令 | 分机内置信令日志 `GET /signaling`；Web 代理 `/api/extensions/{key}/signaling`；页面三个信令标签页 |
| 交付前核对并试拨关键场景 | `scripts/selftest.py` 12 个场景 188 条断言全过；另有 jsdom 页面冒烟 ×2（见第 6 节） |

## 2. 目录结构

```
.
├── docker-compose.yml          # 三服务编排（web + ext1 + ext2）
├── .gitignore
├── sipkit/                     # 两端共用的极简 SIP 报文库（纯标准库）
│   ├── __init__.py
│   └── sipmsg.py               # 解析/序列化、Via/From/To/Contact 参数工具
├── web/                        # FastAPI 试拨页（容器 web）
│   ├── Dockerfile
│   ├── requirements.txt        # fastapi + uvicorn
│   └── app/
│       ├── main.py             # 路由：页面、/api/dial、/api/bursts、会话快照、分机信令/状态代理
│       ├── config.py           # 环境变量/分机目标配置
│       ├── models.py           # DialRequest / BurstRequest / ExtBehavior 校验
│       ├── sip_endpoint.py     # asyncio UDP 传输
│       ├── sipbuild.py         # INVITE/CANCEL/ACK/BYE 报文构造（双路与并发共用）
│       ├── orchestrator.py     # 双路对话状态机、定时器、决胜与撤销/BYE 规则
│       ├── burst.py            # 并发试拨：N 路 INVITE、定时撤销、分机指标/时刻合并
│       ├── ctrl_http.py        # 访问分机控制接口的标准库 HTTP 工具（含 configure_extension）
│       └── static/             # index.html / app.js / styles.css
├── ext/
│   ├── Dockerfile
│   └── sim_extension.py        # 模拟分机：SIP/UDP UAS + 共享调度线程 + HTTP 控制 + 信令日志
└── scripts/
    ├── run_local.sh            # 无 Docker 时本机一键起三进程（测试端口 5061/5062/8000）
    └── selftest.py             # 12 场景端到端断言（仅标准库 + sipkit）
```

## 3. 用 Docker Compose 启动（推荐交付方式）

```bash
docker compose up --build
```

启动后：

- 试拨页：<http://localhost:8000>
- 分机一控制/信令直连：<http://localhost:8081/state>、<http://localhost:8081/signaling>、<http://localhost:8081/calls>
- 分机二控制/信令直连：<http://localhost:8082/state>、<http://localhost:8082/signaling>
- 健康检查：<http://localhost:8000/api/healthz>、`http://localhost:8081/healthz`、`http://localhost:8082/healthz`

| 服务 | 容器内 SIP/UDP | 容器内 HTTP 控制 | 宿主机映射 |
| --- | --- | --- | --- |
| `web`（FastAPI） | 5060 | 8000（FastAPI 本身） | `8000:8000`、`15060:5060/udp` |
| `ext1`（1001 一号分机） | 5060 | 8080 | `8081:8080`、`15061:5060/udp` |
| `ext2`（1002 二号分机） | 5060 | 8080 | `8082:8080`、`15062:5060/udp` |

容器网络内 Web 用服务名 `ext1:5060`、`ext2:5060` 呼叫；分机 200 的 Contact 宣告为
`ext1:5060` / `ext2:5060`，保证 ACK/BYE 回到正确对话。

### 页面操作

**双分机试拨（原有）**

1. 左侧设置**补拨时点**（默认 3s）与**总时限**（默认 12s）。
2. 分别选择两部模拟分机的行为：
   - `只振铃不接`：回 100/180，直到被 CANCEL（回 200(CANCEL)+487(INVITE)）；
   - `立即接听` / `延迟接听`：100/180 后到点回 200（延迟秒数可调）；
   - `拒接`：到点回 486/603/480/503（码可选）；
   - `撤销后迟到接听`：收到 CANCEL 后再等“延迟秒数”向 INVITE 发 200；
   - `同步竞速接听`：到点无条件发 200（用于确定性构造双应答竞争）。
3. 点**开始试拨**；或直接点 8 个**关键场景一键演示**按钮（会自动填参并发起）。
4. 右侧看事件时间线、A/B 路状态 chip；下方三个标签页分别查看
   **本端 SIP 栈**、**分机一 1001 实收**、**分机二 1002 实收**的完整报文（约 1s 刷新）。
5. 接通后可点**挂断**，向赢家发 BYE，分机标签页可看到 BYE/200。

**多路并发试拨（新增）**

1. 在“多路并发试拨 · 一号分机”面板选**一种分机行为**（作用于全部并发路）、
   延迟秒数、**并发路数（2~20）**、**提前撤销路数**与**撤销延迟**。
2. 点**开始并发试拨**，或用 4 个并发预设（⑨ 部分撤销→487、⑩ 全撤销迟到接听、
   ⑪ 满载 20 路、⑫ 并发拒接）。
3. 右侧“并发试拨结果”面板实时显示：
   - 指标卡：**分机等待线程峰值**（共享调度的核心证据，应为 1）、当前等待线程、
     在途定时器峰值/当前、已执行定时任务数；
   - 每行一路：Call-ID、是否计划撤销、状态、终态码、**终态实际发出时刻（分机侧，
     含绝对时钟与相对秒）**、本端收到时刻、撤销时刻。
4. 双分机试拨与并发试拨**共用一号分机**，两者不能同时进行（API 返回 409 并提示）。

### HTTP API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/` | 试拨页 |
| GET | `/api/state` | 分机目标、SIP 监听地址、可选行为 |
| POST | `/api/dial` | 发起双分机试拨，body 为 `DialRequest`，返回 `{session_id}` |
| GET | `/api/sessions/{id}` | 会话快照：状态/结果/各路状态/时间线/本端 SIP 日志 |
| POST | `/api/sessions/{id}/hangup` | 挂断赢家（或提前结束在途路） |
| POST | `/api/bursts` | **发起并发试拨**，body 为 `BurstRequest`，返回 `{session_id}` |
| GET | `/api/bursts/{id}` | 并发会话快照：各路终态/分机侧发出时刻/调度指标/时间线/本端 SIP 日志 |
| GET | `/api/extensions/{key}/signaling?limit=400` | 代理分机信令日志（`ext1`/`ext2`） |
| GET | `/api/extensions/{key}/state` | 代理分机状态：配置 + **共享调度指标** |
| GET | `/api/extensions/{key}/calls` | 代理分机呼叫列表：每路终态码与**实际发出时刻** |
| POST | `/api/extensions/{key}/reset` | 清空分机信令日志与调度指标 |
| GET | `/api/healthz` | 健康检查 |

`POST /api/dial` 示例：

```json
{
  "second_dial_delay": 2.0,
  "total_timeout": 10.0,
  "ext1": {"mode": "ring", "delay": 0.0, "reject_code": 486, "late_delay": 0.8},
  "ext2": {"mode": "auto", "delay": 0.4, "reject_code": 486, "late_delay": 0.8}
}
```

`POST /api/bursts` 示例（8 路并发、3 路在 1s 时提前撤销、分机延迟 2.5s 接听）：

```json
{
  "count": 8,
  "cancel_count": 3,
  "cancel_delay": 1.0,
  "behavior": {"mode": "delay_answer", "delay": 2.5, "reject_code": 486, "late_delay": 0.8}
}
```

发起时 Web 会先调用分机 `POST /reset`（清空旧日志与调度指标）与 `POST /mode`
（下发本次行为），因此每次试拨的分机信令面板与指标只对应本次场景。

## 4. 信令时序（标准补拨场景实测）

```
Web(UAC, :15060)                ext1/1001 (:5061)          ext2/1002 (:5062)
   |-- INVITE A (Call-ID cA, branch bA) ------>|
   |<-- 100 Trying ----------------------------|
   |<-- 180 Ringing (To;tag=t1) ---------------|
   |                                           |
   |        ... 2.0s 补拨时点 ...              |
   |-- INVITE B (Call-ID cB, branch bB) ------------------>|
   |<-- 100 / 180 (To;tag=t2) -----------------------------|
   |<-- 200 OK (Contact: 1002@...:5062) -------------------|   t≈2.4s 首接听=B
   |-- ACK B (新 branch, CSeq 1 ACK, To;tag=t2) ---------->|   每份应答都 ACK
   |   决胜 connected_ext2                                    |
   |-- CANCEL A (复用 branch bA, CSeq 1 CANCEL) -->|
   |<-- 200 OK (CANCEL) ------------------------|
   |<-- 487 Request Terminated (INVITE) --------|
   |-- ACK A (复用 branch bA, CSeq 1 ACK) ----->|   事务层 ACK
   |
   |  （点挂断）
   |-- BYE B (CSeq 2 BYE, To;tag=t2) --------------------->|
   |<-- 200 OK (BYE) --------------------------------------|
```

并发试拨（场景 ⑨：8 路、3 路提前撤销、延迟接听 2.5s）实测时序：

```
Web -- 8×INVITE (各自 Call-ID) --> ext1        t≈0
Web <-- 8×100/180 --------------- ext1
ext1 调度器：waiting_threads=1，timers_pending=8   （8 路共用 1 个调度线程）
Web -- 3×CANCEL -----------------> ext1        t≈1.0s（前 3 路提前撤销）
Web <-- 3×200(CANCEL)+3×487(INVITE)            t≈1.0s  原定时点不再发 200
Web <-- 5×200(INVITE) ----------- ext1         t≈2.5s  各路按自己时点应答
Web -- 5×ACK + 5×BYE(清理) ------> ext1
指标快照：waiting_threads_peak=1，timers_peak=8，tasks_executed=5
```

## 5. 本机无 Docker 时的运行方式（本次实测采用）

当前交付沙箱没有 `docker`/`podman` 且无 root，无法运行 Docker 守护进程；
为完成交付前实测，用与 Compose 完全相同的代码和等价环境变量在本机直跑三个进程
（端口布局改为宿主本地端口，拓扑一致）：

```bash
# 一次性安装依赖（系统 Python 3.11，pip 用户级安装；无 pip 时先 get-pip 引导）
python3 -m pip install --user --break-system-packages 'fastapi>=0.115,<1.0' 'uvicorn[standard]>=0.30'

# 启动 Web + ext1 + ext2（脚本前台跑 Web，后台起两个分机，Ctrl-C 全部清理）
scripts/run_local.sh
#   Web  http://127.0.0.1:8000
#   ext1 SIP/UDP 127.0.0.1:5061  HTTP http://127.0.0.1:8081
#   ext2 SIP/UDP 127.0.0.1:5062  HTTP http://127.0.0.1:8082
```

另开终端跑关键场景自测：

```bash
python3 scripts/selftest.py
# 可选环境变量：WEB_BASE / EXT1_HTTP / EXT2_HTTP / EXT1_SIP
```

## 6. 实测结果（2026-12-08，本机三进程 + 真实 UDP 环回）

`scripts/selftest.py` 覆盖单元往返、页面资源、**12 个关键场景**，
**最终一轮 188 条断言全部通过（退出码 0，连跑两轮结果一致）**：

| # | 场景 | 关键断言 | 结果 |
| --- | --- | --- | --- |
| 单元 | sipkit 报文解析/序列化/地址参数 | INVITE 往返、CRLF、To tag、host:port | ✅ 6/6 |
| 页面 | `/`、`/static/app.js`、`/static/styles.css`、`/api/state` | 200 且两个分机 | ✅ 4/4 |
| 1 | 标准补拨 + 挂断 | A 在 0s 首拨、B 在 2.007s 补拨；B 200 胜出；A 收 1×CANCEL 回 487；双方 ACK；挂断后 B 收 1×BYE 回 200，会话 ended | ✅ 27/27 |
| 2 | 一号拒接 | A 0.3s 回 486 并收 ACK；B 在 0.306s **提前补拨**；延迟 1s 接听；无 CANCEL | ✅ 14/14 |
| 3 | 二号拒接、一号延迟接 | B 在 1.511s 补拨后回 603；A 在 3.012s 回 200 胜出；一路拒接不影响另一路 | ✅ 14/14 |
| 4 | 两路拒接 | 0.406s 即判定 `no_answer_both_rejected`；ext1=486、ext2=603，均收 ACK；不发 CANCEL | ✅ 9/9 |
| 5 | 总时限未接 | deadline 事件 t=4.005s；两路各收 1×CANCEL、回 200(CANCEL)+487；本端共 2×CANCEL | ✅ 12/12 |
| 6 | 撤销后迟到应答（有赢家） | A 3s 胜出 → 对 B 的 CANCEL 早于 B 迟到 200；B 收 CANCEL、回 200(CANCEL)、再发 1×200(INVITE)；Web 对迟到 200 回 ACK 并**仅发 1×BYE**；B 最终 closed | ✅ 21/21 |
| 7 | 超时后迟到应答 | 结果仍 `no_answer_timeout`；ext1 撤销后迟到 200 → ACK → 唯一 BYE → 200；ext2 正常 487 无迟到 200 | ✅ 14/14 |
| 8 | 双路近乎同时接听 | `race_answer` 构造两路同点 200；两份 200 各收 1×ACK；竞争后合计仅 1×BYE（落选）；挂断赢家后合计 2×BYE | ✅ 11/11 |
| 9 | **并发 8 路 · 3 路提前撤销**（延迟接听 2.5s） | 5 路 200（t≈2.504s）、3 路 487（t≈1.005s，撤销时点）；撤销路**原定时点不再发 200**；`waiting_threads_peak=1`、`timers_peak=8`；ext1 实收 8×INVITE/3×CANCEL | ✅ 27/27 |
| 10 | **并发 6 路全撤销 · 撤销后接听** | 6 路全部迟到 200；每路 `final_sent − first_cancel ≈ 1.2s`（实测 1.200~1.201s）；无 487；`waiting_threads_peak=1`；6 路接听对话各收 1×BYE 清理 | ✅ 20/20 |
| 11 | **分机直测（原始 UDP）** | A：INVITE 重传 → 分机重发最近一次应答（180，同 To tag/CSeq），200 仍在首个 INVITE 的原定时点 2.001s 发出；B：延迟接听在 1.0s 被 CANCEL → 200(CANCEL)+487，原定时点过后**未再发 200**；C：撤销后接听按**首次** CANCEL 起算（1.000s），重复 CANCEL 只回 200 不重排 | ✅ 15/15 |
| 12 | **满载 20 路并发** | 20 路全部 200（t≈1.5s）；`waiting_threads_peak=1`、`timers_peak=20`；`cancel_count > count` 被 422 拒绝 | ✅ 7/7 |

页面冒烟（jsdom 24 加载**运行中的真实页面**，驱动脚本在 `/tmp`，未入库）：

- 点击并发预设 ⑨：结果面板渲染 8 行路表，**等待线程峰值=1**、在途定时器峰值=8，
  汇总“终态 8/8 · 接听(200) 5 · 撤销(487) 3”；撤销行显示 487 与分机侧发出时刻
  `03:46:50.645 (+1.005s)`，接听行显示 200 与 `(+2.504s)`；本端 SIP 栈标签页 56 条报文；
  **无页面脚本错误**。
- 点击双分机预设 ①（回归）：横幅“✅ 已接通 二号分机 1002”，A chip“已撤销”、
  B chip“已接听 200”，时间线 15 条，并发面板保持隐藏；无页面脚本错误。

> 调试中发现并修复的问题（最终代码已含修复并复跑全绿）：
> 1. **并发预设按钮误触双路试拨**：旧选择器 `.preset-grid .btn` 覆盖了新增的并发
>    预设按钮，一次点击同时发起并发与双路两个会话，双路会话对 ext1 的复位/改模式
>    把并发会话的呼叫与指标清掉（表现为撤销路仍收到 200）。已改为按
>    `[data-preset]` / `[data-burst-preset]` 精确绑定，并在 API 层增加互斥
>    （一类会话进行中时另一类返回 409），页面加共用提示。
> 2. jsdom 不提供 `fetch`，页面冒烟需在 `beforeParse` 中用 Node 内置 fetch 桥接
>    （仅测试驱动脚本，非交付代码）。

## 7. 实现取舍与未完成项 / 限制

1. **未在本沙箱实际执行 `docker compose up`**：环境无 Docker 二进制/守护进程且无 sudo。
   `docker-compose.yml` 已通过 YAML 解析与逐行人工核对（本次改动不新增服务/端口，
   两个 Dockerfile 均为整目录 COPY，新文件 `burst.py`/`sipbuild.py` 自动打入镜像）；
   功能实测用 `scripts/run_local.sh` 的等价三进程拓扑完成。在有 Docker 的机器上执行
   `docker compose up --build` 即为交付形态。
2. **信令栈是教学/演示级最小实现**：不支持 SIP 注册/鉴权、Digest、重定向、PRACK、
   稳定的事务层重传与完整定时器（仅实现 INVITE 无响应时的 T1 倍增重传兜底；
   分机侧对重传 INVITE 重发最近一次应答）。UDP 环回/容器桥网络无丢包，关键流程不依赖重传。
3. **共享调度的边界**：分机用一个调度线程承载全部定时任务，任务体本身（构造并发送
   一个 UDP 响应）在该线程内同步执行；演示规模（≤20 路、毫秒级任务体）下无可见
   排队时延，未做任务执行与定时调度的进一步分离。分机呼叫表与指标只在 `/reset`
   时清空（Web 每次发起试拨都会先复位），长时间不复位会累积历史呼叫记录。
4. **无媒体面**：INVITE/200 不带 SDP，不建立 RTP，符合“演示限于信令”；
   页面也没有真实语音。
5. **无持久化/鉴权/多用户**：会话保存在 Web 进程内存（重启即失），单值班台演示用途；
   分机控制接口无认证（仅在可信 Docker 网络/本机暴露）。双路试拨与并发试拨共用
   一号分机，二者互斥（进行中的一方会拒绝另一方，HTTP 409）。
6. 模拟分机是脚本化 UAS，不是完整 SIP 终端；其行为由页面对应的 `/mode` 配置驱动，
   场景预设用于覆盖题目要求的全部边界（拒接、延迟、撤销后应答、双拒、超时、竞速、
   并发撤销、满载共享调度）。
7. 前端为原生 JS + 轮询（会话 0.7s、分机信令 1.2s），未引入 WebSocket；
   演示规模下足够，超大日志只渲染最近 80 条/保留最近 500 条（并发会话 800 条）。
8. 并发试拨的“终态实际发出时刻”取自分机 `/calls` 的 `final_sent_epoch`，
   要求 Web 与分机时钟一致（同一 Docker 宿主机/本机均满足）；跨机部署时该列
   仅作参考。

## 8. 本地开发命令备忘

```bash
# 语法检查
python3 -m py_compile sipkit/*.py ext/sim_extension.py web/app/*.py scripts/selftest.py
node --check web/app/static/app.js
python3 -c "import yaml; yaml.safe_load(open('docker-compose.yml'))"

# 本机起服务（见第 5 节）
scripts/run_local.sh

# 全量场景自测
python3 scripts/selftest.py
```

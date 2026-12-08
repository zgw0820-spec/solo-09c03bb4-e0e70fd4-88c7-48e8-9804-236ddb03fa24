# 维修值班台 · FastAPI SIP/UDP 双分机试拨页

给维修值班台用的信令试拨演示：FastAPI 页面作为 SIP/UDP 主叫（UAC），按“先拨 1001、
补拨 1002”的策略呼叫两部模拟分机；首个接听应答决定接通哪一路，落选路按 SIP 规则
CANCEL 或 ACK+BYE。Docker Compose 一键启动 **网页 + 两部可配置行为的模拟分机**，
页面可实时查看本端与每部分机“实收/实发”的完整 SIP 报文。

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
| Docker Compose 启动网页与两部模拟分机 | `docker-compose.yml` 三个服务 `web`/`ext1`/`ext2`，均带 healthcheck |
| 分机可拒接/延迟接听/撤销后应答 | `ext/sim_extension.py` 五种（+竞速测试）模式，HTTP `/mode` 热配置 |
| 查看各分机实收信令 | 分机内置信令日志 `GET /signaling`；Web 代理 `/api/extensions/{key}/signaling`；页面三个信令标签页 |
| 交付前核对并试拨关键场景 | `scripts/selftest.py` 8 个场景 118 条断言全过；另有 jsdom 页面冒烟（见第 6 节） |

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
│       ├── main.py             # 路由：页面、/api/dial、会话快照、挂断、分机信令代理
│       ├── config.py           # 环境变量/分机目标配置
│       ├── models.py           # DialRequest / ExtBehavior 校验
│       ├── sip_endpoint.py     # asyncio UDP 传输
│       ├── orchestrator.py     # 两路对话状态机、定时器、决胜与撤销/BYE 规则
│       ├── ctrl_http.py        # 访问分机控制接口的标准库 HTTP 工具
│       └── static/             # index.html / app.js / styles.css
├── ext/
│   ├── Dockerfile
│   └── sim_extension.py        # 模拟分机：SIP/UDP UAS + HTTP 控制 + 信令日志（纯标准库）
└── scripts/
    ├── run_local.sh            # 无 Docker 时本机一键起三进程（测试端口 5061/5062/8000）
    └── selftest.py             # 8 场景端到端断言（仅标准库 + sipkit）
```

## 3. 用 Docker Compose 启动（推荐交付方式）

```bash
docker compose up --build
```

启动后：

- 试拨页：<http://localhost:8000>
- 分机一控制/信令直连：<http://localhost:8081/state>、<http://localhost:8081/signaling>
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

### HTTP API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/` | 试拨页 |
| GET | `/api/state` | 分机目标、SIP 监听地址、可选行为 |
| POST | `/api/dial` | 发起试拨，body 为 `DialRequest`，返回 `{session_id}` |
| GET | `/api/sessions/{id}` | 会话快照：状态/结果/各路状态/时间线/本端 SIP 日志 |
| POST | `/api/sessions/{id}/hangup` | 挂断赢家（或提前结束在途路） |
| GET | `/api/extensions/{key}/signaling?limit=400` | 代理分机信令日志（`ext1`/`ext2`） |
| POST | `/api/extensions/{key}/reset` | 清空分机信令日志 |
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

发起时 Web 会先调用分机 `POST /reset`（清空旧日志）与 `POST /mode`（下发本次行为），
因此每次试拨的分机信令面板只对应本次场景。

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

迟到应答竞争场景（场景 6/7/8）中，落败路的第二个 200 到达后：

```
Web -> 落败路: ACK（对 200）
Web -> 落败路: BYE（CSeq 递增，bye_sent 守卫，全程仅一次）
落败路 -> Web: 200 OK (BYE)
```

## 5. 本机无 Docker 时的运行方式（本次实测采用）

当前交付沙箱没有 `docker`/`podman` 且无 root，无法运行 Docker 守护进程；
为完成交付前实测，用与 Compose 完全相同的代码和等价环境变量在本机直跑三个进程
（端口布局改为宿主本地端口，拓扑一致）：

```bash
# 一次性安装依赖（系统 Python 3.11，pip 用户级安装）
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
# 可选环境变量：WEB_BASE / EXT1_HTTP / EXT2_HTTP
```

## 6. 实测结果（2026-12-07，本机三进程 + 真实 UDP 环回）

`scripts/selftest.py` 覆盖单元往返、页面资源、8 个关键场景，**最终一轮 118 条断言全部通过（退出码 0）**：

| # | 场景 | 关键断言 | 结果 |
| --- | --- | --- | --- |
| 单元 | sipkit 报文解析/序列化/地址参数 | INVITE 往返、CRLF、To tag、host:port | ✅ 6/6 |
| 页面 | `/`、`/static/app.js`、`/static/styles.css`、`/api/state` | 200 且两个分机 | ✅ 4/4 |
| 1 | 标准补拨 + 挂断 | A 在 0s 首拨、B 在 2.007s 补拨；B 200 胜出；A 收 1×CANCEL 回 487；双方 ACK；挂断后 B 收 1×BYE 回 200，会话 ended | ✅ 27/27 |
| 2 | 一号拒接 | A 0.3s 回 486 并收 ACK；B 在 0.306s **提前补拨**（事件标注“提前补拨”），延迟 1s 接听；无 CANCEL | ✅ 14/14 |
| 3 | 二号拒接、一号延迟接 | B 在 1.511s 补拨后回 603；A 在 3.012s 回 200 胜出；一路拒接不影响另一路 | ✅ 14/14 |
| 4 | 两路拒接 | 0.406s 即判定 `no_answer_both_rejected`；ext1=486、ext2=603，均收 ACK；不发 CANCEL | ✅ 9/9 |
| 5 | 总时限未接 | deadline 事件 t=4.005s；两路各收 1×CANCEL、回 200(CANCEL)+487；本端共 2×CANCEL | ✅ 12/12 |
| 6 | 撤销后迟到应答（有赢家） | A 3s 胜出 → 对 B 的 CANCEL 早于 B 迟到 200；B 收 CANCEL、回 200(CANCEL)、再发 1×200(INVITE)；Web 对迟到 200 回 ACK 并**仅发 1×BYE**；B 最终 closed | ✅ 21/21 |
| 7 | 超时后迟到应答 | 结果仍 `no_answer_timeout`；ext1 撤销后迟到 200 → ACK → 唯一 BYE → 200；ext2 正常 487 无迟到 200 | ✅ 14/14 |
| 8 | 双路近乎同时接听 | `race_answer` 构造两路同点 200；两份 200 各收 1×ACK；竞争后合计仅 1×BYE（落选）；挂断赢家后合计 2×BYE | ✅ 11/11 |

此外用 jsdom 24 加载**运行中的真实页面**做了 DOM 冒烟（驱动脚本在临时目录，未入库）：
点击“① 标准补拨”预设后，横幅变为“✅ 已接通 二号分机 1002”，时间线渲染 15 条，
B chip 显示“已接听 200”；ext1 标签含 `CANCEL sip:1001`（7 个报文块）、
ext2 标签含 `200 OK`/`ACK sip:1002` 且无 CANCEL（5 块）、本端标签 12 块；
点挂断后状态“📴 已结束”、按钮禁用；**无任何页面脚本错误**。

人工导出的真实报文核对（节选，完整转录曾保存于测试机 `/tmp/demo-transcript.txt`）：

- INVITE 含独立 `Call-ID`、`From;tag`、`Via;branch=z9hG4bK…;rport`、`CSeq: 1 INVITE`、`Contact`、`Max-Forwards: 70`；
- CANCEL 与原 INVITE **同一 Via branch**，`CSeq: 1 CANCEL`，Request-URI/From/To/Call-ID 一致；
- 对 487 的事务 ACK 复用 INVITE Via branch、`CSeq: 1 ACK`；
- 对 200 的 ACK 使用**新 Via branch**、携带 UAS 的 To tag、发往 200 的 Contact；
- 挂断 BYE 使用 `CSeq: 2 BYE` 与完整对话 tag。

> 调试中发现并修复的两个问题（最终代码已含修复并复跑全绿）：
> 1. 场景 8 最初用两个 `delay_answer` 对齐计时，CANCEL 与第二路应答同点竞争导致
>    时序偶发，改为新增确定性的 `race_answer` 模式验证双应答决胜；
> 2. 分机 100/180 缺少原因短语映射（显示 Unknown），已补 `100 Trying`/`180 Ringing` 等。

## 7. 实现取舍与未完成项 / 限制

1. **未在本沙箱实际执行 `docker compose up`**：环境无 Docker 二进制/守护进程且无 sudo。
   `docker-compose.yml` 已通过 YAML 解析与逐行人工核对（构建上下文路径、COPY 源、
   端口/健康检查/服务名均与代码默认值一致）；功能实测用 `scripts/run_local.sh` 的
   等价三进程拓扑完成。在有 Docker 的机器上执行 `docker compose up --build` 即为交付形态。
2. **信令栈是教学/演示级最小实现**：不支持 SIP 注册/鉴权、Digest、重定向、PRACK、
   稳定的事务层重传与完整定时器（仅实现 INVITE 无响应时的 T1 倍增重传兜底）；
   UDP 环回/容器桥网络无丢包，关键流程不依赖重传。
3. **无媒体面**：INVITE/200 不带 SDP，不建立 RTP，符合“演示限于信令”；
   页面也没有真实语音。
4. **无持久化/鉴权/多用户**：会话保存在 Web 进程内存（重启即失），单值班台演示用途；
   分机控制接口无认证（仅在可信 Docker 网络/本机暴露）。
5. 模拟分机是脚本化 UAS，不是完整 SIP 终端；其行为由页面对应的 `/mode` 配置驱动，
   场景预设用于覆盖题目要求的全部边界（拒接、延迟、撤销后应答、双拒、超时、竞速）。
6. 前端为原生 JS + 轮询（会话 0.7s、分机信令 1.2s），未引入 WebSocket；
   演示规模下足够，超大日志只渲染最近 80 条/保留最近 500 条。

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

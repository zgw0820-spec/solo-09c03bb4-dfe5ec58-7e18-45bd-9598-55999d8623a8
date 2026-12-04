# QPACK 动态表阻塞演练（FastAPI + pylsqpack）

内网制品网关准备启用 HTTP/3 前的本地演练页：用 **FastAPI** 提供网页与 API，
用 **pylsqpack 1.1.3（ls-qpack）真实完成 QPACK 编解码**，在同一条模拟 QPACK
连接上发送「带重复长头的下载响应」和「不依赖动态表的清单响应」，可分别扣住/
放行**编码流**与**解码反馈流**，并按「编码端已收到的确认」计算潜在阻塞流、
强制执行每轮的阻塞流上限。

打开页面（Docker Compose 启动后）：<http://localhost:8080/>

---

## 1. 演练结论（本仓库样例的实测数字）

固定批次（`app/samples.py`，每轮/每上限都用同一批）：

| 流 | stream id | 内容 | 原始头字段 | 实测头块 | 实测表更新（编码流） |
|---|---|---|---:|---:|---:|
| D1 下载（长头首次出现） | 1 | 10 个重复长头 | 774 B | **559 B**（自包含字面量块） | 0 B |
| D2 下载（重复 #2） | 3 | 同上 | 774 B | **12 B**（动态引用块） | **548 B**（9 条插入指令） |
| D3 下载（重复 #3） | 5 | 同上 | 774 B | **12 B** | 0 B（复用表项） |
| D4 下载（重复 #4） | 7 | 同上 | 774 B | **12 B** | 0 B |
| M 清单 | 9 | 4 个短头（静态表可解） | 76 B | **10 B** | 0 B |

- 批次原始头字段合计 **3172 B**；模拟 HTTP/1.x 头线（`name: value\r\n`）合计 **3348 B**。
- 上限 `cap ≥ 1`、通道最终放行并跑完后，QPACK 实际线字节 =
  头块 **605 B** + 表更新 **548 B** + 容量设置 **3 B**（`3f e1 1f` = Set Capacity 4096）
  + 反馈 **3 B**（D2/D3/D4 的 Section Ack `83 85 87`）= **1159 B**。
- 相对原始头字段节省 **2013 B / 63.5%**；相对 HTTP/1.x 头线节省 **2189 B / 65.4%**。
  表更新是连接级一次性成本：D2 支付 548 B 建表后，D3/D4 的重复长头每条只需 12 B。
- `cap = 0` 时，pylsqpack/ls-qpack 按 `blocked_streams=0` 设置把响应写成自包含
  字面量块（4×559 + 10 = **2246 B** 头块），没有任何流阻塞；合计 2797 B，
  仅靠 Huffman 省 **11.8%**——直观说明上限如何改变编码策略。

### 两种扣住剧本（页面按钮与 `/api/compare` 均可复现）

**A. 扣住编码流（默认引导剧本，cap=2）**

1. 建轮时编码流闸门扣住（容量通告 + D2 的 548 B 表更新都排在队列里），反馈放行。
2. 单步/自动推进：D1 自包含块立即解码（解码序 #1）；M 清单走静态表立即解码（#2）。
3. D2、D3 的 12 B 引用块到达接收端，`Decoder.feed_header` 真实抛出
   `pylsqpack.StreamBlocked`——缺动态表项，两条流进入阻塞；此时潜在阻塞计数 2/2。
4. D4 是第三条动态依赖流，编码端按已收确认计算 `2 ≥ cap(2)`，**在编码端排队
   （`wait_cap`），不编码发送**。
5. 放行编码流：`feed_encoder` 处理排队字节并返回 `[3, 5]`，`resume_header`
   续解 D2/D3，头逐一核对一致；产生的 ACK 经放行的反馈流即时回到编码端，
   计数降到 0；再推进即编码/发送 D4 并解码。
6. 最终解码顺序 **`[D1, M, D2, D3, D4]`**（发送顺序 D1→D2→D3→D4→M，
   清单 M 实际第 2 个解出，演示「清单照常解码」）。

cap 矩阵（中段观察，后端 `GET /api/compare` 实跑）：

| cap | 接收端阻塞流（扣编码流段） | 编码端因上限排队 | 峰值潜在阻塞 | 最终解码顺序 |
|---:|---|---|---:|---|
| 0 | 无 | 无 | 0 | D1→D2→D3→D4→M |
| 1 | D2 | D3、D4 | 1 | D1→M→D2→D3→D4 |
| 2 | D2、D3 | D4 | 2 | D1→M→D2→D3→D4 |
| 3 | D2、D3、D4 | 无 | 3 | D1→M→D2→D3→D4 |
| 4 | D2、D3、D4 | 无（动态流只有 3 条） | 3 | D1→M→D2→D3→D4 |

**B. 扣住解码反馈（cap=2，编码流放行）**

接收端在编码流畅通时直接解出 D1/D2/D3/M（无接收端阻塞），但 D2/D3 的两个
Section Ack（`83`、`85`，共 2 B）被扣在反馈闸门；编码端只按送达的确认记账，
潜在阻塞仍为 2/2，于是 D4 被上限挡在编码端。放行反馈后 ACK 送达
`Encoder.feed_decoder` 并被本引擎解析记账，计数归零，D4 接续。
最终解码顺序 **`[D1, D2, D3, M, D4]`**。

---

## 2. 运行

### Docker Compose（推荐，任务指定方式）

```bash
cd qpack-drill
docker compose up --build
# 浏览器打开 http://localhost:8080
# 停止：docker compose down
```

`Dockerfile` 基于 `python:3.12-slim`，安装固定版本依赖；pylsqpack 1.1.3 提供
`cp310-abi3-manylinux_x86_64` 预编译 wheel，镜像构建不需要编译器。
Compose 带 `/api/health` 健康检查，端口映射 `8080:8080`。

### 本地虚拟环境（无 Docker 时）

```bash
cd qpack-drill
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/python -m uvicorn app.main:app --host 0.0.0.0 --port 8080
# 打开 http://127.0.0.1:8080
```

### 自测

```bash
cd qpack-drill
.venv/bin/python -m unittest discover -s tests -v   # 19 个用例
# 或：.venv/bin/pip install -r requirements-dev.txt && pytest -q
node --check app/static/app.js
```

测试覆盖：反馈指令向量解析、线格式解析器与真实 `StreamBlocked` 预言机在
5 个 cap × 5 个样例共 25 个产物上完全一致、两种剧本的中段/终态时序与字节数、
cap=0 字面量回退、任意闸门切换下的上限不变量、以及经 FastAPI TestClient 的
完整 HTTP 流程。

---

## 3. 页面功能

- **上限选择**：0–4 分段按钮，每轮可设；「开始新一轮」用同一批样例重建连接。
- **两个独立闸门**：编码流、解码反馈各自的「扣住/放行」按钮，即时调用
  `POST /api/sessions/{id}/gate`；闸门卡片显示队列块数/字节与每个排队 chunk。
- **推进方式**：「单步推进」（一次调度迭代）、「自动跑完」（服务端跑到无可推进）、
  「🎬 引导演示」（前端按剧本自动：建轮→逐步→放行编码流→接续，带旁白）、「停止」。
- **流卡片**：每条流显示阶段徽标（待发送/编码端等名额/已发送/接收端阻塞/已解码）、
  原始字节、头块字节、表更新字节、反馈字节、解码顺序号、响应头逐一核对结果；
  展开可见解出的头与样例值对照表、头块/编码流/反馈的完整 hex、QPACK 结构
  （RIC/ΔBase/Base、每个表示是静态索引/动态相对索引/Post-Base/字面量及表项标签）。
- **字节面板**：原始字段 vs 头块/表更新/反馈的条形对比、节省比例、各通道已下发字节。
- **事件时间线**：带 tick/耗时与通道着色的完整日志（连接、编码、闸门、阻塞、
  ACK、流控、核对）。
- **跨上限对比表**：`/api/compare` 用同一引擎无头实跑 0–4 上限 × 两种剧本，
  展示字节拆分、节省率、接收端阻塞流、编码端排队流、中段与最终解码顺序、核对结果；
  每行可「用此上限开一轮」跳到交互式复现。
- `/api/manifest` 返回与清单响应 `content-length: 409` 完全一致的真实 JSON 清单体。

## 4. HTTP API

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/api/health` | 版本与编解码器信息 |
| GET | `/api/samples` | 固定批次定义与字节基数 |
| GET | `/api/manifest` | 清单 JSON 本体（对应 M 的 content-length） |
| POST | `/api/sessions` | 建轮 `{cap, hold_encoder, hold_feedback, table_capacity}` |
| GET | `/api/sessions/{id}` | 完整快照（流、chunk、事件、统计） |
| POST | `/api/sessions/{id}/gate` | `{channel: "encoder"\|"feedback", held: bool}` |
| POST | `/api/sessions/{id}/step` | 推进一个调度迭代 |
| POST | `/api/sessions/{id}/run` | 推进到 idle/done |
| GET | `/api/compare?caps=0,1,2,3,4&script=encoder_hold\|feedback_hold\|both` | 跨上限无头对比 |
| GET | `/`、`/static/*` | 演练页与静态资源 |

## 5. 实现结构与关键设计

```
qpack-drill/
├── app/
│   ├── main.py          # FastAPI 路由、会话注册表、静态页
│   ├── qpack_engine.py  # Session：单连接双闸门、调度器、ACK 记账、快照/事件
│   ├── qpack_wire.py    # 只读 QPACK 线格式解析（反馈指令/头块/编码流）+ 静态表
│   ├── samples.py       # 固定样例批次（D1-D4 重复长头 + M 清单 + 清单 JSON）
│   ├── scenarios.py     # 无头剧本与跨上限对比（页面对比表/测试共用）
│   └── static/          # index.html / styles.css / app.js（原生 JS，无构建）
├── tests/               # 19 个 unittest 用例
├── Dockerfile / docker-compose.yml / .dockerignore
└── requirements.txt / requirements-dev.txt
```

- **真实编解码边界**：所有头块与表更新字节都来自 `Encoder.encode`
  （返回 `(encoder_stream_data, header_block)`）；所有解出的头都来自
  `Decoder.feed_header` / `feed_encoder` + `resume_header`。引擎不伪造任何
  QPACK 字节或解码结果。
- **阻塞是真实的**：编码流被扣住时，引用动态表的块在接收端真实触发
  `pylsqpack.StreamBlocked` 并进入 pylsqpack 的 pending 块队列；放行后由
  `feed_encoder` 返回解除阻塞的流 id，再 `resume_header` 完成解码。
- **上限记账（演练控制器，可见、可测）**：引擎解析送达编码端的反馈中的
  Section Acknowledgment，维护 `dynamic_sent - acked_sids` 作为
  `potential_blocked`；调度器在放行一条「预期动态依赖」的重复流前检查
  `potential < cap`，否则把该流置为 `wait_cap`（在编码端排队、不编码发送）。
  每次状态变化都记录峰值并由测试断言不变量。round cap 同时如实接入
  `Decoder(capacity, cap)` 与 `Encoder.apply_settings(capacity, cap)`。
- **依赖判定双保险**：调度用样例分组预测（D1 首次出现为字面量、D2+ 为重复引用），
  编码后再用一个全新的、未喂过编码流的 `pylsqpack.Decoder` 对实际块做
  预言机分类（抛 `StreamBlocked` 即动态依赖），统计与展示以真实字节为准；
  自研线格式解析器的 `uses_dynamic` 在全部产物上与预言机一致（测试锁定）。
- **与 ls-qpack 自身策略的关系**：ls-qpack 在 `STAGE_2` 下对「首次见到的
  头」输出自包含字面量块、对重复头产出插入指令+引用块，并依据 apply_settings
  的 `blocked_streams` 与 `feed_decoder` 的 ACK 维护库内风险流计数。演练控制器
  在其之前做显式预算调度，因此两条机制在本剧本中一致：cap=0 时库直接回退
  全字面量；cap≥1 且控制器不超预算时，重复流稳定产出 12 B 引用块，ACK 到达后
  库内风险名额释放，排队流再编码即为引用形式。
- **字节口径**：`raw_field_bytes = Σ(name+value)`；`raw_http1_wire_bytes`
  另加每字段 `": "` 与 `\r\n` 共 4 B；QPACK 侧分别统计头块、表更新（每次
  `encode` 的编码流输出）、容量设置与反馈字节，均可在页面按流/按通道核对。

## 6. 自测与实测环境说明

已在本工作容器内完成：

- `python -m unittest discover -s tests`：**19/19 通过**（Python 3.11 +
  pylsqpack 1.1.3 + FastAPI 0.165.1，venv 位于 `qpack-drill/.venv`，已 gitignore）。
- 用锁定依赖启动真实 `uvicorn app.main:app`（即 Dockerfile 的 CMD），
  curl 验证 `/`、`/static/*`、`/api/health`、`/api/samples`、`/api/manifest`、
  `/api/compare` 均 200；用 httpx 走完建轮→单步→run→闸门→run 的完整 HTTP 流程。
- 用 jsdom 26 加载真实 `index.html` + `app.js`，以真实会话快照为夹具驱动渲染，
  **16/16 渲染断言通过、0 个前端运行时错误**（5 张流卡、阻塞/排队徽标、
  对比表 5 行、15 条日志、hex/解析结构、闸门翻转均正常）；`node --check app.js` 通过。
- `docker-compose.yml` 经 YAML 解析校验。

**未完成 / 环境限制（如实说明）**：

1. 当前沙箱容器内**没有 Docker CLI 与 Docker 守护进程**（无 `docker`/
   `docker compose`/`podman`/socket，仅有镜像自带的 `docker-init`），因此
   未能在此环境实际执行 `docker compose up --build` 与容器内验证。Compose 与
   Dockerfile 已按标准编写并通过配置校验，依赖版本与本地实测一致、pylsqpack
   为 abi3 manylinux wheel；在有 Docker 的机器上执行第 2 节命令即可启动。
2. 沙箱无 Chromium/Playwright，未做真实浏览器截图；前端行为由 jsdom + 语法
   检查 + API 契约测试覆盖。
3. 演练是**协议语义级本地仿真**（闸门为应用层队列，字节经真实 pylsqpack
   编解码），不包含真实 QUIC/HTTP/3 网络栈、丢包/乱序与时延；闸门的扣住/
   放行等价于对 QPACK 控制流的人为延迟/扣留，足以演示阻塞机理与接续过程。

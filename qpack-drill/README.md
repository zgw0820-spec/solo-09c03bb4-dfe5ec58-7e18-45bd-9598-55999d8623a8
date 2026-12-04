# QPACK 动态表阻塞演练（FastAPI + pylsqpack）

内网制品网关准备启用 HTTP/3 前的本地演练页：用 **FastAPI** 提供网页与 API，
用 **pylsqpack 1.1.3（ls-qpack）真实完成 QPACK 编解码**，在同一条模拟 QPACK
连接上发送「带重复长头的下载响应」和「不依赖动态表的清单响应」，可分别扣住/
放行**编码流**与**解码反馈流**，并按「编码端已收到的确认」计算潜在阻塞流、
强制执行每轮的阻塞流上限。

排查卡顿时可在页面**保存演练现场**生成分享链接：同事打开链接即由 pylsqpack
重建一条独立的模拟连接（当时的阻塞流、已收确认、闸门队列与字节统计原样恢复），
可接着单步或切换闸门；记录持久化在数据卷中，重启后链接仍可用。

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

**数据卷**：Compose 定义命名卷 `qpack-drill-data` 挂到容器 `/app/data`
（环境变量 `QPACK_DRILL_DATA_DIR` 指向此处）。保存的演练现场以 JSON 文件
存放在该卷中，`docker compose down` 后再 `up`、甚至重建镜像，分享链接
依然有效；`docker compose down -v` 才会连卷一起删除。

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
.venv/bin/python -m unittest discover -s tests -v   # 34 个用例
# 或：.venv/bin/pip install -r requirements-dev.txt && pytest -q
node --check app/static/app.js
```

测试覆盖：反馈指令向量解析、线格式解析器与真实 `StreamBlocked` 预言机在
5 个 cap × 5 个样例共 25 个产物上完全一致、两种剧本的中段/终态时序与字节数、
cap=0 字面量回退、任意闸门切换下的上限不变量、经 FastAPI TestClient 的
完整 HTTP 流程，以及**保存/恢复**：有积压（编码流或反馈被扣、流阻塞、流等
名额）时导出→恢复出的连接状态逐字段一致并可续跑到 `done`、原轮/记录/各恢复
轮互不影响、同一轮多份保存各自独立、恢复链（恢复→续跑→再保存→再恢复）、
并发推进时导出恒落在操作边界、存储重启（同目录新建 Store）后链接可用、
损坏/未知 id 的失败路径。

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
- **保存演练现场 / 分享链接**：「💾 保存现场」把当前轮导出为不可变记录并生成
  `/?restore=<id>` 链接；同一轮可保存多个进度、各有独立链接，自动推进途中也可
  保存（导出在会话锁内完成，只落在单步/闸门操作的边界上）。打开链接时服务端用
  pylsqpack 新建一条独立连接并重放操作日志：当时的阻塞流（真实挂在 pylsqpack
  的 pending 队列里）、编码端已收确认与字节统计、仍扣在闸门队列里的表更新/反馈
  全部按保存时刻重建，可接着单步或切换闸门。原轮、已保存记录与每次恢复出的轮
  互不影响；恢复失败（链接失效/记录损坏）时页面留在当前轮。页面下方列表展示
  所有已保存现场（时间、cap/tick/状态、阻塞与队列摘要），支持复制链接、页内
  恢复与删除。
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
| POST | `/api/sessions/{id}/snapshots` | 保存当前现场 → `{snapshot_id, url_path, meta}`（201） |
| GET | `/api/snapshots` | 列出所有已保存现场（摘要，新的在前） |
| POST | `/api/snapshots/{id}/restore` | 恢复为独立新轮并返回其快照；未知 id 404、记录损坏 400 |
| DELETE | `/api/snapshots/{id}` | 删除一份已保存现场 |
| GET | `/api/compare?caps=0,1,2,3,4&script=encoder_hold\|feedback_hold\|both` | 跨上限无头对比 |
| GET | `/`、`/static/*` | 演练页与静态资源；`/?restore=<id>` 打开即恢复 |

## 5. 实现结构与关键设计

```
qpack-drill/
├── app/
│   ├── main.py          # FastAPI 路由、会话注册表、快照端点、静态页
│   ├── qpack_engine.py  # Session：单连接双闸门、调度器、ACK 记账、快照/事件、
│   │                    #   操作日志导出与重放恢复
│   ├── qpack_wire.py    # 只读 QPACK 线格式解析（反馈指令/头块/编码流）+ 静态表
│   ├── samples.py       # 固定样例批次（D1-D4 重复长头 + M 清单 + 清单 JSON）
│   ├── scenarios.py     # 无头剧本与跨上限对比（页面对比表/测试共用）
│   ├── snapshots.py     # 已保存现场的磁盘存储（原子写、限量淘汰、id 校验）
│   └── static/          # index.html / styles.css / app.js（原生 JS，无构建）
├── data/                # 运行期生成：保存的现场 JSON（Compose 挂命名卷，已 gitignore）
├── tests/               # 34 个 unittest 用例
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
- **保存/恢复的实现（操作日志 + 重放）**：pylsqpack 的 Encoder/Decoder 是 C
  扩展对象、不可直接序列化，因此 `Session` 在锁内记录一份**确定性操作日志**
  （构造参数 + 每次 `step`/`set_gate`）。保存即在会话锁内导出日志——`step`/
  `set_gate` 全程持锁，导出只会落在两个已完成操作之间，自动推进途中保存也
  不会截到单步或闸门操作的中途。恢复时新建一条 pylsqpack 连接并按序重放，
  于是阻塞流真实挂回 pylsqpack 的 pending 队列、编码端 ACK 记账与字节统计、
  闸门里扣住的表更新/反馈全部按保存时刻重建；引擎对同一操作序列完全确定
  （仅事件耗时等墙面时钟不同），测试逐字段断言恢复轮与原轮一致。记录本身
  不可变，恢复出的轮是全新对象：三方互不影响。

## 6. 自测与实测环境说明

已在本工作容器内完成：

- `python -m unittest discover -s tests` 与 `pytest -q`：**34/34 通过**
  （Python 3.11 + pylsqpack 1.1.3 + FastAPI 0.165.1，venv 位于
  `qpack-drill/.venv`，已 gitignore）。
- 用锁定依赖启动真实 `uvicorn app.main:app`（即 Dockerfile 的 CMD，
  `QPACK_DRILL_DATA_DIR` 指向临时目录），curl 验证 `/`、`/static/*`、
  `/api/health`、`/api/samples`、`/api/manifest`、`/api/compare` 均 200；
  用 httpx 走完建轮→单步→run→闸门→run 的完整 HTTP 流程。
- **保存/恢复实测**：建轮（cap=2、扣编码流）跑到有积压的中段（D2/D3 阻塞、
  D4 等名额、编码流闸门扣 551B）→ 保存得链接 → 恢复出独立新轮（阻塞流、
  队列、潜在阻塞计数原样）→ 放行编码流续跑到 `done` 且头核对一致、
  QPACK 合计 1159B，原轮保持 `settled` 不动；**杀掉 uvicorn 进程用同一数据
  目录重启**（等价于容器重启带卷）后同一链接再次恢复并续跑成功；扣反馈剧本
  （2 个 ACK 被扣）同样验证；自动推进（`/run`）与保存并发请求 6 轮，所有
  保存均落在操作边界且全部可恢复；未知/畸形 id 恢复返回 404，当前轮不受
  影响。
- 用 jsdom 26 加载真实 `index.html` + `app.js`、以运行中的真实服务为后端：
  **16/16 渲染断言通过、0 个前端运行时错误**（保存按钮与列表渲染、保存后
  列表增长与旁白、页内恢复与地址栏链接更新、恢复轮可继续单步、直接用
  `?restore=<id>` 打开页面即恢复且显示 2 条阻塞流与闸门队列、坏链接留在
  当前轮）；`node --check app.js` 通过。
- `docker-compose.yml` 经 YAML 解析校验（含命名卷与环境变量）。

**未完成 / 环境限制（如实说明）**：

1. 当前沙箱容器内**没有 Docker CLI 与 Docker 守护进程**（无 `docker`/
   `docker compose`/`podman`/socket，仅有镜像自带的 `docker-init`），因此
   未能在此环境实际执行 `docker compose up --build` 与容器内验证。Compose 与
   Dockerfile 已按标准编写并通过配置校验，依赖版本与本地实测一致、pylsqpack
   为 abi3 manylinux wheel；数据卷持久化语义已用「同一数据目录重启 uvicorn
   进程」等价验证。在有 Docker 的机器上执行第 2 节命令即可启动。
2. 沙箱无 Chromium/Playwright，未做真实浏览器截图；前端行为由 jsdom + 语法
   检查 + API 契约测试覆盖。
3. 演练是**协议语义级本地仿真**（闸门为应用层队列，字节经真实 pylsqpack
   编解码），不包含真实 QUIC/HTTP/3 网络栈、丢包/乱序与时延；闸门的扣住/
   放行等价于对 QPACK 控制流的人为延迟/扣留，足以演示阻塞机理与接续过程。
4. 保存的记录格式带版本号（`version: 1`）；若未来引擎语义变化导致旧操作
   日志重放结果不同，需要按版本迁移——当前未实现跨版本迁移。

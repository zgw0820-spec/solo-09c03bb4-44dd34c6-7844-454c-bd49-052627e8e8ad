# Kubernetes Service 拓扑路由演练（Topology Routing Lab）

一个用 **FastAPI + 原生前端** 实现的演练页，模拟 Kubernetes Service
基于 EndpointSlice 的拓扑感知路由（Topology Aware Hints）。运维在网页上导入
EndpointSlice JSON，填写来源区请求速率与端点承载上限，系统求解跨区流量最小的
端点分配并生成 hints，还可以切换端点就绪态、按来源区试发请求观察落点。

在此基础上新增了 **⑥ 超时重试 · 在途名额试发模式**：可为每个端点设置模拟处理
耗时与最大在途数，按来源区发**一笔**请求，指定每次尝试的等待时长并开关重试；
页面实时展示每次尝试的目标/结果、请求结论与各端点在途名额，用来直观回答
“超时后换端点重试会不会把后端在途数挤满”。

## 业务规则

1. 导入的 EndpointSlice 最多 **3 个可用区、10 个端点**；
2. 每个**就绪**端点必须分配给一个**有流量**（速率 > 0）的来源区；
3. 每个来源区的请求速率在分给它的端点之间**均摊**；
4. 端点均摊到的负载不得超过其**承载上限**；
5. 在所有可行分配中，取**跨区请求速率总和最低**的一种生成 Topology Hints；
6. **就绪状态（或任何输入）一变，立即停用旧 hints**；后台重算完成时若代际已
   落后，迟到结果直接丢弃，绝不启用旧状态的计算结果；
7. 重算中或无解时，按**全体就绪端点均摊**兜底并标出超载点；没有就绪端点时报
   **不可达**。

## 目录结构

```
app/
  main.py          FastAPI 路由（/api/* 与静态页）
  solver.py        纯函数求解器：DFS 枚举 + 跨区代价剪枝 + 兜底均摊
  importer.py      EndpointSlice JSON 解析与校验（zone / deprecatedTopology）
  store.py         线程安全状态存储、代际守卫、worker 线程异步重算
  lab.py           超时重试 / 在途名额演练引擎（轮次隔离、尝试编排、后端处理模拟）
  static/index.html  单页前端（无构建步骤）
samples/sample-endpointslice.json  示例 EndpointSlice
tests/
  test_solver.py   求解器单元测试（可直接 python 运行）
  test_api.py      API 端到端测试（含代际守卫、兜底、批量试发）
  test_lab.py      试发模式端到端自测（超时重试 / 满员拒接 / 并发争用 / 轮次隔离，71 项断言）
Dockerfile / docker-compose.yml    容器化启动
```

## 用 Docker Compose 启动

```bash
docker compose up --build
# 打开 http://localhost:8000
```

环境变量 `RECOMPUTE_DELAY`（默认 0.6 秒）人为拉长重算耗时，便于在页面上观察
“重算中”的兜底状态与代际作废；生产演示可调小。

## 本地直接运行（无 Docker 时）

```bash
pip install -r requirements.txt
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

## 测试

```bash
python tests/test_solver.py   # 求解器单元测试（10 项）
python tests/test_api.py      # API 端到端测试（RECOMPUTE_DELAY 可调）
python tests/test_lab.py      # 试发模式自测（71 项断言，含真实计时）
```

> 本机无 pytest 时三个脚本均可直接 `python` 运行；`test_lab.py` 使用
> `with TestClient(app)` 的常驻事件循环，因为演练引擎的后端处理与重试编排
> 是请求内拉起的 asyncio 任务，非常驻 portal 会在单个请求结束后销毁循环。
> 无 Docker 的环境也可用
> `PYTHONPATH=.pylibs/lib/python3.11/site-packages python -m uvicorn app.main:app --host 0.0.0.0 --port 8000`
> 按 Dockerfile 的同一启动命令本地验证。

## 超时重试 · 在途名额试发模式（卡片 ⑥）

### 交互与参数

- **各端点参数**：`处理耗时 (ms)`（模拟后端处理一笔请求的时间，0~60000）与
  `最大在途数`（该端点同时接单的名额上限，0~1000 整数），在卡片⑥的端点表中
  编辑后点“应用演练参数”。这两个参数**不是路由求解输入**，应用时不递增
  generation、不作废 hints、不触发重算；已在途尝试按接单时捕获的耗时跑完，
  新参数只影响之后的派发与准入（名额上限立即按新值判定）。
- **发一笔请求**：选择来源区，填写“每次尝试等待时长 (ms)”（默认 600），
  勾选/取消“超时换端点重试一次”，点“发一笔请求”。按钮不会因请求进行中而
  禁用，可连续并发发送；等待期间也能在卡片③切换端点就绪态。
- 页面每 250ms 轮询 `/api/lab/state`：端点表实时刷新 `在途 x/y` 徽标与
  占用条；请求卡片按最新在前展示，每条尝试给出目标端点/所在区、当时路由
  （hints 或兜底及 reason、gen）、等待窗/处理耗时/各事件时间戳、准入前后
  名额、客户端结果与“迟到回复”标记；顶部统计给出进行中/成功/超时失败/
  拒接/迟到回复/当前在途合计。

### 状态机与关键不变量

一笔请求最多两次尝试（首投 + 至多一次换端点重试）：

1. **选点**：每次尝试派发瞬间都重新读取 `store` 的生效路由——hints 取该来源区
   的归属端点（并过滤当前未就绪者），否则取全体就绪端点兜底；候选按固定顺序
   做每来源区轮转。重试时若首投目标仍在当前候选中，选其后的下一个候选
   （循环），保证“换端点”；路由已变化则按轮转游标选当前候选。
2. **准入**：`在途数 >= 最大在途数` 时该次尝试立即 `rejected`（不排队、不创建
   后端任务、不占名额）。检查与自增在同一个无 `await` 的同步段内完成，
   asyncio 协作式调度下不会出现并发穿透。
3. **处理与名额**：接单即 `在途 +1`，后端任务按该次尝试捕获的 `service_ms`
   `sleep`，完成时才 `在途 -1`。因此客户端超时后，旧尝试仍占名额直到后端
   处理完——这正是“重试会不会挤满后端”的放大来源：首投超时的旧尝试不释放，
   重试又在另一个端点新增一个在途。
4. **超时与重试**：客户端用 `wait_ms` 等待回复；时限内后端完成则尝试
   `success`、请求结论 `success`。超时则尝试记 `timeout`；仅当重试开关开且
   **当前路由**仍存在与首投目标不同的候选端点时，派发第二次尝试；否则请求以
   `timeout_failed` 返回。第二次尝试同样受名额约束，满员即 `rejected`，
   请求结论为 `rejected`。
5. **迟到回复不改结论**：后端在客户端超时后完成时，只把尝试标记为
   `late=True`（“迟到回复”），请求结论在客户端结案时已固定，后端回调
   绝不回写结论。
6. **轮次隔离**：每次 `POST /api/import` 或 `POST /api/reset` 都调用
   `lab_engine.start_round(...)` 开启新 `Round`：新轮拥有独立的在途计数器、
   轮转游标与请求记录；旧轮的编排任务被取消（等待中的旧请求标记
   `superseded`，**不会在新一轮重试**），但旧的后端处理任务**不取消**——
   已接单尝试继续跑完并只释放旧轮自己的计数器，不可能改动新轮名额或记录。

### 自测覆盖（`tests/test_lab.py`，71 项断言，真实计时）

- 120ms 处理 / 1000ms 等待：首投成功、不重试、名额即时释放；
- 1200ms 处理 / 120ms 等待 + 重试：目标序列 `10.0.1.11 → 10.0.1.12`；
  超时结案瞬间两端点各占 1 名额；后端迟到完成后两条尝试均带 `late`，
  请求结论始终 `timeout_failed`，名额最终归零；
- cap=1 连发 4 笔（重试关）：轮转结果为接单 e11、接单 e12、拒接 e11、
  拒接 e12；两笔接单请求随后成功，拒接终态不变；
- cap=3 连发 4 笔（1000ms 处理 / 150ms 等待 / 重试开）：峰值在途
  e11=3、e12=3、合计 6（4 个首投 + 2 个重试接单），2 个重试被满员拒接，
  8 次尝试中 6 个已接单尝试全部超时并迟到完成，最终名额归零——量化复现
  “超时重试放大在途、最终触发拒接”；
- 等待中把首投端点下线：下线端点仍占 1 名额；重试按切换后的当时路由走
  `fallback(computing)`，落点为其余就绪端点之一；
- 重置 + 重新导入：新轮 id 变化、记录为空、在途全 0；等待超过旧后端耗时后
  新轮始终干净，旧轮计数器自行释放、旧结论不变；等待中切轮的旧请求被标记
  `superseded` 且只有首投、不产生重试。

另用真实 uvicorn（Dockerfile 同一启动命令）跑过 `/tmp/smoke_lab.py` 等价
HTTP 流程：页面与新卡片正常下发、上述超时重试/争用/轮次隔离流程全部符合
预期，服务日志无异常。本沙箱无 `docker` 二进制与 daemon，未能实际执行
`docker compose up --build`；但镜像仅依赖 `requirements.txt` 中既有包
（无新增依赖），`docker-compose.yml` 与 Dockerfile 未改构建逻辑，compose
YAML 已解析校验通过。

## HTTP 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/api/state` | 完整演练快照（端点/速率/当前路由/代际/计算状态） |
| POST | `/api/import` | 导入 EndpointSlice JSON（对象） |
| POST | `/api/config` | 更新 `zone_rates` 和/或端点 `capacities` |
| POST | `/api/endpoints/{id}/ready` | 切换端点就绪态 `{"ready": true|false}` |
| POST | `/api/simulate` | 按来源区试发 `{"source_zone": "...", "count": n}`（批量落点回放，原卡片⑤） |
| GET | `/api/lab/state` | 试发模式快照：当前轮次、各端点 `service_ms/max_inflight/inflight`、统计、请求与逐次尝试记录 |
| POST | `/api/lab/send` | 发一笔请求 `{"source_zone": "...", "wait_ms": 600, "retry": true}`，立即返回含首投记录的请求对象 |
| POST | `/api/lab/settings` | 批量设置端点演练参数 `{"settings":[{"endpoint_id":"...","service_ms":800,"max_inflight":2}]}`（不触发代际重算） |
| POST | `/api/reset` | 清空状态并开启新一轮演练 |

路由响应 `route.mode`：

- `hints`：存在可行分配，`endpoint_zone`/`zone_endpoints` 给出归属，`hints`
  给出可回填 EndpointSlice 的提示结构，`cross_zone_rate` 为最低跨区速率；
- `fallback`（`reason=computing|infeasible`）：全体就绪端点均摊，
  `overloaded` 标出超载端点；`reachable=false` 表示无就绪端点、不可达。

## 求解器说明

规模上界为 3^10 = 59049 种“端点→来源区”分配，DFS 枚举即可：

- 叶节点校验“每个有流量区至少 1 个端点”和容量约束；
- 跨区速率随深度单调不减，累计代价已严格高于已知最优的分支直接剪枝；
- 同代价分支不剪枝（可行性只有叶节点才能判定），最坏无解场景实测约 45ms；
- 多个最优解代价相同时保留最先找到的确定结果。

## 代际守卫（generation guard）

- 导入、改速率/容量、切就绪态都会令 `generation += 1` 并清空当前 hints；
- 重算运行在**独立 worker 线程的专属事件循环**，不阻塞 Web 请求；
- 重算结果落库前比对代际：不匹配则计入 `stale_discarded` 并丢弃，
  保证“旧状态的计算结果迟到也不能启用”。

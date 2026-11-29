# UDP 旁路抓包台

机房值班员用的旁路抓包对照台：业务报文与镜像副本都走**真实 UDP**，网页上
选源端口开抓、暂停/恢复抓包端读包、发样例，再按报文编号把「业务收包」与
「各轮抓包结果」逐条对照，从而区分：

* **遥测丢包** —— 发送端清单里有、业务侧根本没收到；
* **漏抓** —— 业务侧收到了、抓包侧没记下（镜像队列满 / 换轮封存时未记下）。

## 启动

```bash
docker compose up --build
```

* 值班页 <http://localhost:8080>
* 内置收发端 HTTP <http://localhost:8081/state>
* UDP：业务 `9100/udp`、镜像 `9101/udp`、业务转发落地 `9300/udp`

可调环境变量：

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `MIRROR_QUEUE_CAPACITY` | 8 | 每轮镜像队列容量（份） |
| `CAPTURE_DELAY_MS` | 0 | 抓包线程每批处理耗时（模拟抓包端慢） |

### 值班操作

1. 填**源端口**（如 40000），点「开新一轮并封存旧轮」。
2. 需要调查时点「暂停抓包端读包」；业务转发与业务收包不受影响。
3. 发一批样例（可设「每 N 条不发」模拟上游遥测丢包）。
4. 在「按报文编号对照」里查这批编号，或直接点「对照最近一批」。
5. 收尾：「仅封存当前轮」或直接开下一轮。

## 实现要点

### 旁路不阻塞业务

```
发送端 ──UDP──> console 业务端口 ──立即转发(UDP)──> agent 落地端
                    │
                    └─ 登记业务收包（按报文编号）
发送端 ──UDP──> console 镜像端口 ─> 有界镜像队列(按轮分桶) ─> 抓包线程 ─> 抓包结果
```

* 业务线程先 `sendto` 转发，再 `record_business` 登记，二者都在业务 socket
  线程里完成，不等待抓包侧。
* 镜像端口是独立 socket + 独立线程；`accept_mirror` 只做一次有界 `append`。
  桶满 → 丢弃副本、给该编号记 `dropped_full`、返回 `full`，调用方立刻返回。
* 抓包线程 `worker_step` 从队首取一批、可在 `CAPTURE_DELAY_MS` 后提交；
  暂停时一步也不取（已出队未提交的会放回队首）。

### 轮次与封存

* 每轮有 32 位随机令牌，写进报文头；业务收包/镜像副本按令牌归属轮次，
  不依赖到达顺序。未知令牌只做业务登记/丢弃副本。
* 「开新一轮」= 封存旧轮 + 开新轮，在 hub 同一把锁内完成：
  1. 旧轮队列中尚未取走的副本全部清出（`leftover`，计入漏抓）；
  2. 旧轮「业务已收到但抓包未记下」的编号一律计入漏抓，并按
     `queue_full` / `leftover_in_queue` / `sealed_not_recorded` 归因；
  3. 冻结快照（`frozen`），此后只读。
* 封存后到达的**在途旧副本**（已出队、提交晚于封存）提交时被拒绝，计入
  hub 级 `late_copy_drops`：不改动冻结快照，也不会进入新轮队列（队列按轮
  分桶，旧桶已清空）。封存后到达旧轮的业务报文仍转发，但只计入
  `late_business_by_round`。

### 对照口径

`GET /api/lookup?ids=...` 对每个报文编号给出：

* `receipt`：业务侧是否收到、哪个轮次、源端口是否相符；
* `rounds[]`：各轮的抓包结论 —— `caught` / `queue_full` /
  `leftover_in_queue` / `sealed_not_recorded` / `pending`。

由此：`receipt == null` → 遥测丢包；`receipt != null` 且本轮 `caught=false`
→ 漏抓（并给出原因）。

## 测试

```bash
# 本机（需要 Flask）
pip install -r requirements.txt
python -m unittest discover -s tests -v

# 或走 compose 的 test profile
docker compose --profile test run --rm tests
```

测试分三层，全部走真实 UDP/HTTP：

* `tests/test_collector.py`：队列满只丢副本、暂停/恢复、封存结算、在途旧
  副本、源端口过滤、并发换轮守恒；
* `tests/test_e2e_udp.py`：进程内真实 UDP（业务/镜像/转发）+ 内置收发端，
  覆盖队列满、暂停、遥测丢包 vs 漏抓、换轮；
* `tests/test_http_stack.py`：起 console 与 agent 两个进程，全部经网页
  HTTP API 操作，验证值班员的实际使用路径。

## 余项

* 抓包结果与收包登记在内存里（轮次上限 300、收包 20 万），没有落盘/导出；
* 鉴权、多值班员并发操作未做（取父锁串行化，但无用户体系）；
* UDP 本身无重传，样例发送用固定间隔；高突发下内核收包缓冲仍可能丢，
  这属于链路丢包，不计入本台的「漏抓」口径；
* 本机环境无 Docker，`docker compose` 配置已按 compose v2 写好但未实际
  `up` 验证；进程级全栈测试（两个进程、真实 UDP/HTTP）已通过。

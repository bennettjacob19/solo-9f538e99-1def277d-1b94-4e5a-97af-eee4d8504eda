# 拒收演练：两份 256 KiB、同一 QUIC 连接各一条流、共用在途窗口

> 对应接口：`POST /api/reject-drill`（Swagger 在 `/docs` 可直接发起）。
> 场景：诊断文件被服务端拒收后，采集器还要把另一份传完。

## 1. 演练目标与硬性约束

| 约束 | 实现方式 |
| --- | --- |
| 两份 **256 KiB** 样例经**原路 A 实传** | 客户端只经 relay A 建连；演练结束校验 relay B 双向转发数均为 0 |
| **同一个 QUIC 连接**内、每份**各用一条流** | 连接内开三条客户端双向流：`f1`(sid 0)、`f2`(sid 4)、控制流(sid 8)；返回两端 ODCID 且必须一致 |
| 两条流共用在途上限 **2～8 块**，每块 **16 KiB** | `InFlightWindow(limit=window_limit)`，每份 16 块 |
| 正文块**交给 QUIC 时占用额度**，收到对应**写盘确认时释放** | `send_stream_data` 前 `acquire(fid, seq)`；收到 `ack` 帧才 `release(fid, seq)` |
| 第一份先**占满额度** | f1/f2 两个发送协程并发，但 f1 先调度；窗口满后 f2 阻塞在 `acquire` |
| 服务端写好首块但**暂扣确认**，第二块模拟**写盘失败**、经 QUIC **回报拒收** | f1#0 落盘并 `held_ack=0`；f1#1 不写盘，回 `reject` 帧并删除半成品 |
| **第一份不得留下成品** | 拒收时 `unlink` 半成品；最终再校验 `.part` 与成品名都不存在 |
| 客户端收到拒收即**停止第一份、收回额度**，让第二份**填满窗口** | `f1_stop=True`、`window.reclaim_all("f1")` 一次性收回 [0,1]；f2 随即获得额度。填满判据：f1 无在途块且当前在途额度全部属于 f2（`window_filled_event`） |
| f2 填满后，**先**把扣住的确认**实际送达**，**再**确认 f2 的正文块 | 控制流发 `release-acks`；服务端等待 `window_filled_event` 后，先发 f1#0 ACK（独立数据报 + 30ms 间隔），再按序发 f2 ACK |
| **迟到确认不得释放第二份的额度** | 窗口按 `(fid, seq)` 记账；f1#0 的额度已在拒收时收回，迟到 ACK 命中 `owner is None`，记入 `late_acks_ignored`，窗口不变 |
| 第二份在**原连接传完**并**校验落盘** | f2 16 块全部 ACK、收到 receipt 后，客户端再读盘重算 SHA-256 与期望比对 |

## 2. 关键收发顺序（两块额度，实测时间线）

```
client: f1#0 交给 QUIC，占 1 个额度（window 1/2）
server: f1#0 写盘，ACK 暂扣（held）
client: f1#1 交给 QUIC，占满额度（window 2/2，peak=2）
client: f2#0 想占额度 -> 阻塞等待
server: f1#1 写盘失败 -> 经 QUIC 回报 reject，删除 f1 半成品
client: 收到 reject -> 停止 f1，收回额度 [0,1]（window 0/2）
client: f2 取得释放出的额度并接管窗口（在途块全部属于 f2，峰值仍为 2）
client: 控制流发 release-acks（服务端等 window_filled 事件）
server: 扣住的 f1#0 ACK 实际发出（先于任何 f2 ACK）
client: f1#0 迟到 ACK -> 忽略，window 占用不变（未释放 f2 额度）
client: RESET_STREAM 拆除 f1
server: 按序发 f2#0、f2#1、… 的写盘确认；客户端逐块释放、f2 持续上传直至 16 块
server: f2 16 块收齐落盘，回 receipt（SHA-256）并 FIN
client: 读盘复核 SHA-256 一致，确认 f1 无残留、relay B 零流量
```

完整逐毫秒时间线在返回体的 `timeline`，精简后的关键序列在 `key_order`。

## 3. 应用协议（同一连接、多条双向流）

每条流首行为 JSON 头，`\n` 分隔；文件流其后是定长 16 KiB 二进制正文，
服务端→客户端为逐行 JSON 控制帧。

```text
客户端 -> 服务端（文件流头）: {"kind":"file","fid":"f1|f2","name":...,"size":262144,
                              "chunks":16,"chunk_size":16384,"sha256":...}
客户端 -> 服务端（控制流头）: {"kind":"control"}
服务端 -> 客户端（控制帧）  : {"type":"ack","fid":...,"seq":n}
                              {"type":"reject","fid":"f1","seq":1,"reason":...}
                              {"type":"receipt","fid":"f2","bytes":...,"sha256":...,"saved_to":...}
客户端 -> 服务端（控制命令）: {"type":"release-acks"}
```

## 4. 请求与返回

### 请求 `POST /api/reject-drill`

| 字段 | 默认 | 范围 | 说明 |
| --- | --- | --- | --- |
| `window_limit` | 2 | 2～8 | 两条流共用的在途上限（块，每块 16 KiB） |
| `pace_ms` | 10 | 0～1000 | 每块交给 QUIC 后的节奏间隔 |
| `seed_f1` / `seed_f2` | 101 / 202 | int | 两份样例的随机种子（内容可复现） |
| `overall_timeout_s` | 30 | 5～120 | 总超时 |

### 返回要点

- `connection`：两端 ODCID 及 `odcid_match`、三条流的 stream id、`relay_path_used="A"`；
- `files.f1`：`status=rejected`、`reject_frame`、交给 QUIC 的块数（2）、
  拒收时收回的额度 `[0,1]`、`finished_artifact_left=false`、`partial_removed=true`；
- `files.f2`：`status=completed`、交给 QUIC 的块数（16）、回执 SHA-256 与
  **落盘复核** SHA-256（`sha256_match_on_disk`）、`saved_to`；
- `window`：`limit_chunks / peak_chunks / final_used_chunks`、
  正常释放序列 `releases`（全部属于 f2）、拒收收回 `reclaimed_on_reject`、
  **迟到确认** `late_acks_ignored`（含 f1#0）；
- `relays`：relay A/B 双向转发与丢包计数（B 必须全 0）；
- `key_order` / `timeline`：关键收发顺序与逐毫秒事件；
- `error`：非空即演练失败。

## 5. 运行

```bash
docker compose up --build
# 两块额度自测（默认）
scripts/e2e_reject.sh                       # 等价于 window_limit=2
# 其它上限（2～8）
scripts/e2e_reject.sh http://127.0.0.1:8000 8
# 在途窗口记账的离线单元自测（无需 aioquic / 网络，纯标准库）
scripts/test_window.sh
```

## 6. 设计说明与边界

- **为什么 release-acks 要提前发**：服务端在放行前不会确认 f2，若客户端先等
  “f2 填满之后的状态”再发命令，f2 会因额度耗尽永久阻塞。因此命令在拒收后
  立即下发，服务端等待客户端置位的 `window_filled_event`（在途额度全部由 f2
  占用）后才真正放行，保证“先填满、后确认”。
- **“填满”的判据为什么是“在途全部属于 f2”而不是“服务端收到 N 块”**：f2 与
  拒收存在调度竞态——f2 可能在拒收处理前已先取得 1 个额度。此时若按“服务端
  必须写满 `window_limit` 块”才放行，会与客户端“等额度”互相死等。客户端的
  窗口记账是权威：f1 无在途、且在途块都属于 f2 时，后续额度只会被 f2 取得，
  即视为 f2 已接管并填满窗口；在途峰值仍等于 `window_limit`。
- **为什么按 `(fid, seq)` 而不是只按 seq 记账**：两份文件的块序号都从 0 开始，
  只按 seq 会让迟到的 f1#0 确认误释放 f2#0 的额度。
- **RESET_STREAM 的时机**：迟到的 f1#0 ACK 实际收到之后才 RESET f1 流，避免在
  半关闭流状态下发送反向数据的协议歧义；RESET 仅表示客户端停止上传该流。
- **额度是应用层窗口**：与 QUIC 自身的流/连接级 flow control（配置为 64 MiB）
  相互独立，演练中真正限制在途块数的是 `InFlightWindow`。

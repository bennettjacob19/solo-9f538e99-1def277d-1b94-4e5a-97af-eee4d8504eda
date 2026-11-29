# 采集器上传演练（FastAPI + aioquic）：换路 + 拒收

服务内置两个可反复执行的 QUIC 演练，打开 `http://127.0.0.1:8000/docs` 即可发起：

1. **换路演练** `POST /api/drill`：客户端经两路本地 UDP 转发（原路 A / 备用路 B）
   向 QUIC 服务端实传一个样例文件，在**同一 QUIC 连接、同一上传流**上演练
   “收到半份 → 探测备用路 → 换路 → 收完前关原路”；备用路可模拟任一方向断流，
   不通则报告失败、原路传到结束。
2. **拒收演练** `POST /api/reject-drill`：两份 **256 KiB** 样例经**原路 A** 实传、
   在**同一 QUIC 连接内各用一条流**，共用 2～8 块（每块 16 KiB）的在途额度窗口；
   第一份占满窗口后被服务端拒收（首块写盘但暂扣确认、次块模拟写盘失败），
   客户端停传并收回额度，第二份填满窗口后在原连接传完并校验落盘 SHA-256；
   迟到确认不得释放第二份的额度。详见 [`docs/rejection-drill.md`](docs/rejection-drill.md)。

## 快速开始

```bash
docker compose up --build
# 打开 http://127.0.0.1:8000/docs
#   POST /api/drill         换路演练
#   POST /api/reject-drill  拒收演练（默认两块额度）
```

本地裸跑（Python 3.11+）：

```bash
pip install -r requirements.txt
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

## 演练过程（与实现对应）

1. 客户端经**转发路 A** 与 QUIC 服务端握手，在一条双向流（上传流）上发送
   `JSON 头 + 文件正文`，末尾 FIN；
2. 服务端实收**半个文件**时触发换路：客户端把备用路 B 登记为连接的第二条
   network path，aioquic 自动向 B 发 `PATH_CHALLENGE` 探测——**探测期间正文
   继续走路 A**（`backup_cut=up|down` 时 B 路对应方向被中继丢弃）；
3. B 路验证通过（`PATH_RESPONSE` 回来）后，客户端把 B 提升为当前路径：后续正文
   经 B 送达、回执（ACK 及最终回执）经 B 带回；确认"B 路已送正文且已带回回执"后、
   **在文件收完前**切断路 A，剩余部分全部走 B；
4. B 路不通（探测超时）→ 报告失败，文件由路 A 传到结束；
5. 服务端收齐后在**同一上传流**上回送 JSON 回执（字节数、SHA-256、服务端视角的
   分路统计）。

## API

- `POST /api/drill` — 换路演练。参数：
  `size`（文件大小）、`chunk_size`、`pace_ms`（发送节奏）、
  `backup_cut`（`none|up|down`，备用路断流方向）、`probe_timeout_ms`、
  `settle_ms`、`seed`（内容可复现）。
- `POST /api/reject-drill` — 拒收演练。参数：
  `window_limit`（共用在途上限，2～8 块）、`pace_ms`、`seed_f1`、`seed_f2`。
  返回各流结果（f1 拒收无残留 / f2 完成）、在途峰值 `window.peak_chunks`、
  关键收发顺序 `key_order`、迟到确认 `late_acks_ignored` 与成品 SHA-256
  （回执 + 落盘双重比对）。
- `GET /api/paths` — 两路转发的实时计数与断流状态。
- `GET /api/health` — 健康检查。

换路演练返回要点：`switch_result`（success/failed/skipped）、`packets`（两路实收/丢弃包数）、
`bytes_received_when_path_a_closed`（关原路时已收字节数）、`file.sha256_*`（成品
SHA-256 及比对）、`connection`（两端 ODCID 一致证明同一连接、`upload_stream_id`）、
`body_bytes_via`、`endpoint_packets_received`、`timeline`（演练时间线）。

## 验证

```bash
scripts/e2e.sh             # 换路：换路成功 / 上行断流 / 下行断流
scripts/e2e_reject.sh      # 拒收演练（默认两块额度，含顺序/SHA/零残留断言）
scripts/e2e_reject.sh http://127.0.0.1:8000 8   # 8 块额度
scripts/test_window.sh     # 在途窗口记账离线自测（纯标准库，无需网络/aioquic）
```

## 结构

```
app/
  main.py          FastAPI 入口（/docs、/api/drill、/api/reject-drill、/api/paths）
  core.py          换路演练编排 + 常驻 QUIC server（按会话类型分派服务端协议）
  reject_drill.py  拒收演练：双流上传、共用在途窗口、暂扣/放行确认、拒收与落盘
  flow_window.py   共用在途额度窗口（纯标准库，可离线自测）
  quic_parts.py    换路演练 QUIC 客户端/服务端协议（aioquic），路径登记/提升
  relay.py         UDP 转发中继，支持单向断流与包计数
  certs.py         启动时生成自签名证书
docs/
  rejection-drill.md  拒收演练的约束、时序、协议与返回字段说明
tests/
  test_flow_window.py 在途窗口记账自测（python -I 直接运行）
```

说明：aioquic 暂无客户端主动换路的公开 API，换路演练使用了其 RFC 9000 路径管理机制
的内部接口（`_network_paths`，代码中有标注），语义与真实 QUIC 连接迁移一致；
拒收演练使用公开的多流接口（`get_next_available_stream_id` / `reset_stream`）。

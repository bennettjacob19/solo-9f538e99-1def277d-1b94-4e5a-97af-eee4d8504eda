#!/usr/bin/env bash
# 在途窗口记账离线自测（纯标准库，无需 aioquic / 网络）。
# 用两块额度（window=2）按拒收演练的真实时序驱动 InFlightWindow：
#   f1 占满 -> f2 阻塞 -> f1 拒收、收回额度 -> f2 填满 ->
#   迟到的 f1 ACK 不得释放 f2 额度 -> f2 正常 ACK 逐块释放。
set -euo pipefail
cd "$(dirname "$0")/.."
python3 -I tests/test_flow_window.py

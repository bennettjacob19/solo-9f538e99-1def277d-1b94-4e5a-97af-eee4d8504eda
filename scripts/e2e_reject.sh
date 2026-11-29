#!/usr/bin/env bash
# 拒收演练端到端验证（默认两块额度）。
# 用法: scripts/e2e_reject.sh [base_url] [window_limit]
set -euo pipefail
BASE="${1:-http://127.0.0.1:8000}"
LIMIT="${2:-2}"

curl -s -X POST "${BASE}/api/reject-drill" \
  -H 'Content-Type: application/json' \
  -d "{\"window_limit\":${LIMIT},\"seed_f1\":101,\"seed_f2\":202}" \
| python3 -c "
import json, sys
r = json.load(sys.stdin)
if r.get('error'):
    print('ERROR:', r['error']); sys.exit(1)

c, f1, f2, w = r['connection'], r['files']['f1'], r['files']['f2'], r['window']
a, b = r['relays']['path_a_original'], r['relays']['path_b_backup']

print('drill_id            :', r['drill_id'])
print('same connection     :', c['odcid_match'], 'streams:', c['stream_ids'])
print('f1 status           :', f1['status'], 'reject:', f1['reject_frame']['type'],
      'at seq', f1['reject_frame']['seq'])
print('f1 chunks handed    :', f1['chunks_handed_to_quic'],
      'reclaimed:', f1['credits_reclaimed_on_reject'],
      'artifact_left:', f1['finished_artifact_left'],
      'partial_removed:', f1['partial_removed'])
print('f2 status           :', f2['status'], 'chunks handed:', f2['chunks_handed_to_quic'])
print('f2 sha receipt/disk :', f2['sha256_match_receipt'], f2['sha256_match_on_disk'])
print('window limit/peak   :', w['limit_chunks'], '/', w['peak_chunks'],
      'final used:', w['final_used_chunks'])
print('reclaimed on reject :', w['reclaimed_on_reject'])
print('late ACKs ignored   :', w['late_acks_ignored'])
print('normal releases     :', len(w['releases']), 'all f2:',
      all(x['fid'] == 'f2' for x in w['releases']))
print('relay A up/down     :', a['up_forwarded'], '/', a['down_forwarded'])
print('relay B up/down     :', b['up_forwarded'], '/', b['down_forwarded'])
print()
print('key order:')
for i, e in enumerate(r['key_order'], 1):
    print(f'  {i:2d}. {e}')

# ---- 硬性断言 ----
assert c['odcid_match'] is True
assert c['relay_path_used'] == 'A'
assert f1['status'] == 'rejected' and f1['chunks_handed_to_quic'] == 2
assert f1['finished_artifact_left'] is False and f1['partial_removed'] is True
assert f2['status'] == 'completed' and f2['chunks_handed_to_quic'] == 16
assert f2['sha256_match_receipt'] and f2['sha256_match_on_disk']
assert w['peak_chunks'] == w['limit_chunks'] == int('${LIMIT}')
assert w['final_used_chunks'] == 0
assert w['reclaimed_on_reject'] == [0, 1]
assert any(x == {'fid': 'f1', 'seq': 0} for x in w['late_acks_ignored'])
assert all(x['fid'] == 'f2' for x in w['releases'])
assert b['up_forwarded'] == 0 and b['down_forwarded'] == 0
# 关键顺序：f1 占满 -> 服务端拒收 -> 客户端收回 -> f2 接管/填满窗口 ->
#          暂扣确认实际送达（迟到、忽略）-> f2 首块确认 -> f2 回执 -> 落盘校验
ko = ' | '.join(r['key_order'])
assert 'REJECT' in ko and 'reclaim credits' in ko
assert ko.index('reclaim credits') < ko.index('f2 filled the shared window')
assert ko.index('f2 filled the shared window') < ko.index('held ACK f1#0 now actually transmitted')
assert ko.index('held ACK f1#0 now actually transmitted') < ko.index('ACK f2#0 transmitted to client')
assert 'receipt' in ko and 'verified f2 on disk' in ko
print()
print('ALL ASSERTIONS PASSED')
"

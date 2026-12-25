"""Compares what a producer got confirmed with what a consumer read afterwards."""
import json, sys

acked, read, last, gaps = {}, {}, None, 0
for line in open(sys.argv[1]):
    if "producer_send_success" in line:
        r = json.loads(line)
        acked[r["offset"]] = r["value"]
for line in open(sys.argv[2]):
    offset, value = line.rstrip("\n").split("\t")
    offset = int(offset.split(":")[1])
    gaps += last is not None and offset != last + 1
    last, read[offset] = offset, value
lost = sum(read.get(o) != v for o, v in acked.items())
twice = len(read) - len(set(read.values()))
print(f"confirmed {len(acked)}, read {len(read)}, lost or changed {lost}, gaps {gaps}, twice {twice}")
sys.exit(bool(lost or gaps or twice or not acked))

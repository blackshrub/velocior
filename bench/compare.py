"""Compare the complete recovered range with the confirmations from kafka-verifiable-producer."""
import json
import sys

first, end, sent = map(int, sys.argv[3:])
acked, summary = {}, None
with open(sys.argv[1]) as events:
    for line in events:
        if "producer_send_success" in line:
            event = json.loads(line)
            offset = event["offset"]
            if offset in acked:
                sys.exit(f"two confirmations for offset {offset}")
            acked[offset] = event["value"]
        elif "tool_data" in line:
            summary = json.loads(line)
confirmed = len(acked)
if not confirmed or not summary or (summary["sent"], summary["acked"]) != (sent, confirmed):
    sys.exit(f"incomplete producer run: {confirmed} confirmations, summary {summary}")

# A send can reach the journal without its confirmation reaching the producer. The
# producer uses each decimal number from 0 to sent - 1 once, including these sends.
seen = bytearray(sent)
read = changed = gaps = twice = 0
with open(sys.argv[2]) as records:
    for line in records:
        offset, value = line.rstrip("\n").split("\t")
        offset = int(offset.split(":")[1])
        gaps += offset != first + read
        read += 1
        number = int(value)
        if not 0 <= number < sent or str(number) != value:
            sys.exit(f"unexpected value at offset {offset}")
        twice += seen[number]
        seen[number] = 1
        changed += acked.pop(offset, value) != value
lost = len(acked) + changed
print(f"confirmed {confirmed}, read {read} of {end - first}, lost or changed {lost}, gaps {gaps}, twice {twice}")
sys.exit(bool(lost or gaps or twice or first + read != end))

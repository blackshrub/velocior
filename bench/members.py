"""Checks what the members of a group say they read: every record, and how many twice."""
import json, sys

ranges, count, commits = {}, 0, 0
for name in sys.argv[2:]:
    for line in open(name):
        r = json.loads(line) if line.startswith("{") else {}
        commits += r.get("name") == "offsets_committed" and r["success"]
        for p in r.get("partitions", []) if r.get("name") == "records_consumed" else []:
            ranges.setdefault(p["partition"], []).append((p["minOffset"], p["maxOffset"] + 1))
            count += p["count"]
different = 0
for partition, all in ranges.items():
    end = 0
    for low, high in sorted(all):
        different += max(0, high - max(low, end))
        end = max(end, high)
wanted = int(sys.argv[1])
print(f"read {different} different records of {wanted}, {count - different} of them twice, places stored {commits} times")
sys.exit(different != wanted)

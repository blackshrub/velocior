"""The clients of run.sh: a producer and two consumers that count along, and a line of measurements every 10 seconds.

    clients.py BEGIN DURATION      when the run began (seconds since 1970) and how long it lasts (seconds)

Every partition gets the numbers 1, 2, 3 and so on. Whoever reads it knows which number comes next, and a higher one means that records are lost. Faults go to
log.txt with their second of the run. At the end one line for each check, OK or WRONG. Ends with the number of wrong ones, or with 99 if this program broke off.
"""
import os
import sys
import threading
import time
from collections import Counter


def broken(*error):
    sys.__excepthook__(*error)
    os._exit(99)


sys.excepthook, threading.excepthook = broken, lambda failed: broken(*failed[:3])
from confluent_kafka import Consumer, Producer, TopicPartition  # noqa: E402
from confluent_kafka.admin import AdminClient, NewTopic  # noqa: E402

work, rate, begin, duration = os.environ["WORK"], float(os.environ["RATE"]), float(sys.argv[1].replace(",", ".")), int(sys.argv[2])
zero = time.monotonic() - (time.time() - begin)
server, topic, partitions = {"bootstrap.servers": "127.0.0.1:9092"}, "orders", 6
lock = threading.Lock()
acknowledged = [0] * partitions  # the highest number of each partition that the server has confirmed
read = [0] * partitions  # the highest number of each partition that a consumer has got
ends = [-1] * partitions  # the highest offset of each partition that a consumer has got
latencies = []  # of the records confirmed since the last line, in milliseconds
count = Counter()
finished = threading.Event()


def seconds():
    return time.monotonic() - zero


def note(text):
    with open(f"{work}/log.txt", "a") as log:
        log.write(f"{seconds():6.0f}  {text}\n")


def age(name):
    """Seconds since run.sh touched this file: "disturbed" at the end of a disturbance, "server.pid" when it started the server again."""
    try:
        return time.time() - os.stat(f"{work}/{name}").st_mtime
    except FileNotFoundError:
        return float("inf")


def number_of(message):
    return int(message.value().split(b" ", 1)[0])


def payload(number):
    return (b"%d " % number).ljust(1024, b".")


def behind():
    return sum(max(0, confirmed - got) for confirmed, got in zip(acknowledged, read))


def check(due, message):
    """Looks at one record. due: the number that comes next in each partition of this consumer, unknown until the first record after an assignment."""
    partition, number, offset = message.partition(), number_of(message), message.offset()
    with lock:
        if message.key() != str(partition).encode() or message.value() != payload(number):
            count["changed"] += 1
            if count["changed"] <= 10:
                note(f"WRONG: changed key or value in partition {partition} at offset {offset}")
        expected = due.get(partition) or min(number, read[partition] + 1)
        if number > expected:
            count["lost"] += number - expected
            note(f"LOST: partition {partition} goes from {expected - 1} to {number} at offset {offset}")
        elif number < expected:
            restarted = age("server.pid") < 60
            count["back"] += not restarted
            note(f"partition {partition} goes back from {expected - 1} to {number} at offset {offset}, {'after a restart' if restarted else 'WRONG: without a reason'}")
        if number <= read[partition]:
            count["again"] += 1
            count["twice"] += offset > ends[partition]
        read[partition], ends[partition], due[partition] = max(read[partition], number), max(ends[partition], offset), number + 1


def consume(name):
    due = {}

    def assigned(_, given):
        due.clear()
        print(f"{seconds():6.0f}  {name} gets the partitions {sorted(place.partition for place in given)}", file=sys.stderr)

    consumer = Consumer(server | {"group.id": "readers", "group.protocol": "classic", "auto.offset.reset": "earliest", "auto.commit.interval.ms": 1000})
    consumer.subscribe([topic], on_assign=assigned)
    while not finished.is_set():
        message = consumer.poll(0.2)
        if message is not None and message.error():
            print(f"{seconds():6.0f}  {name}: {message.error()}", file=sys.stderr)
        elif message is not None:
            check(due, message)
    consumer.close()


def delivered(error, message):
    with lock:
        if error:
            count["refused"] += 1
            if count["refused"] <= 10:
                note(f"REFUSED: partition {message.partition()} number {number_of(message)}: {error}")
        else:
            acknowledged[message.partition()] = max(acknowledged[message.partition()], number_of(message))
            latencies.append(message.latency() * 1000)


def produce():
    """The same number of records every second, to each partition in turn."""
    began, sent = seconds(), 0
    while seconds() < duration:
        partition, number = sent % partitions, sent // partitions + 1
        try:
            producer.produce(topic, payload(number), str(partition), partition, on_delivery=delivered)
            sent += 1
        except BufferError:  # the queue of the client is full, because the server was away for long
            time.sleep(0.1)
        time.sleep(max(0, began + sent / rate - seconds()))


def confirm():
    while True:
        producer.poll(0.1)


def memory():
    """Memory of the server in kB, nothing while it is away. What the system can take back at any time (LazyFree) does not count: the server keeps the
    records that were written last there, up to half of the memory of the machine."""
    try:
        with open(f"{work}/server.pid") as pid, open(f"/proc/{pid.read().strip()}/smaps_rollup") as rollup:
            sizes = {line.split()[0]: int(line.split()[1]) for line in rollup if line.endswith("kB\n")}
        return sizes["Rss:"] - sizes.get("LazyFree:", 0)
    except (OSError, KeyError):
        return None


def share(values, part):
    """The value that this part of the records does not exceed, 0 without records. values: how often each value occurred."""
    rest = part * sum(values.values())
    for value in sorted(values):
        rest -= values[value]
        if rest <= 0:
            return value
    return 0


def third(second, start=0):
    """The third of the time between start and the end that has the 10 seconds before this second: 0, 1 or 2."""
    return (second - start - 5) * 3 // (duration - start)


# 40 MB are 2 minutes at the usual rate. A consumer that is further behind misses records.
admin = AdminClient(server)  # has to stay until the answer is there
admin.create_topics([NewTopic(topic, partitions, 1, config={"retention.bytes": "40000000"})])[topic].result(30)
# No record is ever given up, and none waits for others: the latency is that of the server.
producer = Producer(server | {"enable.idempotence": True, "acks": "all", "message.timeout.ms": 0, "linger.ms": 0})
readers = [threading.Thread(target=consume, args=(name,), daemon=True) for name in ("consumer 1", "consumer 2")]
writer = threading.Thread(target=produce, daemon=True)
for thread in [*readers, threading.Thread(target=confirm, daemon=True), writer]:
    thread.start()

half = duration // 2  # from then on it is always the same server
peaks, quiet = [0] * 3, [Counter(), Counter(), Counter()]
with open(f"{work}/samples.csv", "w", buffering=1) as samples:
    samples.write("seconds,memory_kb,median_ms,p99_ms,lag,free_bytes,disturbed\n")
    for second in range(10, duration + 1, 10):
        time.sleep(max(0, second - seconds()))
        with lock:
            batch, lag = Counter(round(latency, 2) for latency in latencies), behind()
            latencies.clear()
        disturbed, used, disk = age("disturbed") < 20, memory(), os.statvfs(f"{work}/disk")
        if second > half + 10:
            peaks[third(second, half)] = max(peaks[third(second, half)], used or 0)
        if not disturbed:
            quiet[third(second)].update(batch)
        times = f"{share(batch, 0.5) or ''},{share(batch, 0.99) or ''}"
        samples.write(f"{second},{used or ''},{times},{lag},{disk.f_bavail * disk.f_frsize},{int(disturbed)}\n")

writer.join()
count["refused"] += producer.flush(60)
limit = seconds() + 60
while behind() and seconds() < limit:
    time.sleep(0.1)
finished.set()
for reader in readers:
    reader.join(60)

wrong = 0


def result(good, text):
    global wrong
    wrong += not good
    print("OK    " if good else "WRONG ", text, flush=True)


result(all(not reader.is_alive() for reader in readers), "both consumers stopped and closed their groups")
result(not (count["lost"] or count["refused"] or count["back"] or count["twice"] or count["changed"]),
       f"{sum(read)} read, {count['changed']} changed, {count['lost']} missing, {count['refused']} never confirmed, {count['again']} read again after a rebalance or "
       f"a restart ({count['twice']} of them stored twice), {count['back']} times back without a reason")
result(sum(acknowledged) and not behind(), f"every acknowledged record was read: {behind()} of {sum(acknowledged)} were not")
result(all(peaks) and peaks[2] <= 1.25 * peaks[0], f"memory in the second half: at most {peaks[2] / 1024:.0f} MB in its last third, {peaks[0] / 1024:.0f} MB in its first")
first, last = share(quiet[0], 0.99), share(quiet[2], 0.99)
result(0 < last <= 2 * first, f"latency: 99 % within {last} ms in the last third, {first} ms in the first, both without the disturbed lines")
group = Consumer(server | {"group.id": "readers"})
places = group.committed([TopicPartition(topic, partition) for partition in range(partitions)], timeout=30)
# One partition ahead of its end must not cancel another one behind.
caught_up = set()
for place in places:
    if place.error is None and 0 <= place.partition < partitions:
        high = group.get_watermark_offsets(place, timeout=30)[1]
        if place.offset == high == ends[place.partition] + 1:
            caught_up.add(place.partition)
missing = sorted(set(range(partitions)) - caught_up)
result(not missing, f"partitions where the group, the reader and the end of the log disagree: {missing}")
os._exit(wrong)

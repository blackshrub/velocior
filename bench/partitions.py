"""The client of partitions.sh: one step for each call, against the server at 127.0.0.1:9092.

    python partitions.py create|spread|load|restart|verify COUNT

COUNT partitions are in topics of 1,000 partitions each, the last topic has the rest."""
import gc, random, struct, sys, time
from functools import partial
from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

EACH = 1000
RATE, SECONDS, CHOSEN, PRODUCERS = 10_000, 10, 100, 4
PAYLOAD = random.Random(1).randbytes(1024 - 16)
# The client gives up as late as it can: partitions.sh decides when a step has taken too long.
CLIENT = {"bootstrap.servers": "127.0.0.1:9092", "socket.timeout.ms": 300_000}
# A record leaves at once, so the client adds no wait of its own to the latency.
PRODUCER = CLIENT | {"acks": "all", "linger.ms": 0, "socket.nagle.disable": True, "message.timeout.ms": 0}


def place(number):
    return f"parts-{number // EACH:05}", number % EACH


def record(number, offset):
    return struct.pack(">QQ", number, offset) + PAYLOAD


def chosen(count):
    return random.Random(1).sample(range(count), min(CHOSEN, count))


def until_readable(client, count):
    """Asks for the metadata until it has all partitions, each with a leader."""
    while True:
        try:
            topics = client.list_topics(timeout=300).topics
            for first in range(0, count, EACH):
                topic = topics.get(place(first)[0])
                size = min(EACH, count - first)
                if topic is None or topic.error or len(topic.partitions) != size:
                    break
                if any(p.error or p.leader < 0 or not 0 <= i < size for i, p in topic.partitions.items()):
                    break
            else:
                return
        except KafkaException:
            pass
        time.sleep(0.01)


def refuse(errors, count):
    if errors:
        sys.exit(f"{len(errors)} of {count} records were not acknowledged, the first one because of: {errors[0]}")


def create(count):
    admin = AdminClient(CLIENT)
    admin.list_topics(timeout=300)  # the connection is there before the time counts
    begin = time.perf_counter()
    for first in range(0, count, EACH):
        name = place(first)[0]
        admin.create_topics([NewTopic(name, min(EACH, count - first), 1)])[name].result()
    confirmed = time.perf_counter() - begin
    until_readable(admin, count)
    print(f"{confirmed:.3f} s until the last topic was confirmed, "
          f"{time.perf_counter() - begin:.3f} s until the metadata of all partitions could be read")


def spread(count):
    # Keep only one topic's partitions in the producer. With a large number of
    # topics the client can spend most of this step revisiting idle partitions.
    errors = []
    begin = time.perf_counter()
    for first in range(0, count, EACH):
        producer = Producer(PRODUCER)
        for number in range(first, min(first + EACH, count)):
            topic, partition = place(number)
            producer.produce(topic, record(number, 0), partition=partition, on_delivery=lambda e, _: e and errors.append(e))
            producer.poll(0)
        producer.flush()
        del producer
    took = time.perf_counter() - begin
    refuse(errors, count)
    print(f"{took:.3f} s until one record in every partition was acknowledged")


def load(count):
    numbers = chosen(count)
    targets = [place(n) for n in numbers]
    producers = [Producer(PRODUCER) for _ in range(PRODUCERS)]
    waits, errors, total, late = [], [], RATE * SECONDS, 0

    def reported(error, _, due):
        (errors if error else waits).append(error or time.perf_counter() - due)

    # One record for each partition that does not count: then every producer has its connection and its metadata.
    for i, (topic, partition) in enumerate(targets):
        producers[i % PRODUCERS].produce(topic, record(numbers[i], 1), partition=partition,
                                         on_delivery=lambda e, _: e and errors.append(e))
    for producer in producers:
        producer.flush()
    refuse(errors, len(targets))
    begin = time.perf_counter() + 0.1
    for number in range(total):
        due = begin + number / RATE
        while True:
            for producer in producers:
                producer.poll(0)
            now = time.perf_counter()
            if now >= due:
                break
        late = max(late, now - due)
        i = number % len(targets)
        topic, partition = targets[i]
        value = record(numbers[i], 2 + number // len(targets))
        producers[i % PRODUCERS].produce(topic, value, partition=partition, on_delivery=partial(reported, due=due))
    while len(waits) + len(errors) < total:
        for producer in producers:
            producer.poll(0)
    refuse(errors, total)
    waits.sort()
    median, most, tail, longest = (waits[min(int(total * share), total - 1)] * 1000 for share in (0.5, 0.99, 0.999, 1))
    print(f"median {median:.2f} ms, 99 % {most:.2f} ms, 99.9 % {tail:.2f} ms, maximum {longest:.2f} ms, "
          f"{total} records to {len(targets)} partitions, the client itself was at most {late * 1000:.2f} ms late")


def loaded(count):
    numbers = chosen(count)
    rounds, extra = divmod(RATE * SECONDS, len(numbers))
    # One spread record in each partition and one warmup per chosen partition.
    return {n: 2 + rounds + (i < extra) for i, n in enumerate(numbers)}


def restart(count):
    # Ready before the server is killed. The line that comes is the time at which the server was started again.
    last = record(count - 1, loaded(count).get(count - 1, 1))
    print("ready", flush=True)
    begin = float(input())
    producer, errors = Producer(PRODUCER), []
    until_readable(producer, count)
    readable = time.time() - begin
    topic, partition = place(count - 1)
    producer.produce(topic, last, partition=partition, on_delivery=lambda e, _: e and errors.append(e))
    producer.flush()
    took = time.time() - begin
    refuse(errors, 1)
    print(f"{readable:.3f} s until the metadata of all partitions could be read, "
          f"{took:.3f} s until a record in the last partition was acknowledged")


def verify(count):
    """Outside the timings, replay every offset including warmup and the last write after restart."""
    lengths = loaded(count)
    lengths[count - 1] = lengths.get(count - 1, 1) + 1
    consumer = Consumer(CLIENT | {"group.id": "verify", "enable.auto.commit": False,
                                  "enable.partition.eof": True, "fetch.wait.max.ms": 10,
                                  "auto.offset.reset": "error"})
    checked = 0
    try:
        for first in range(0, count, EACH):
            page = range(first, min(first + EACH, count))
            pending = {place(n): n for n in page}
            seen = [0] * len(page)
            consumer.assign([TopicPartition(t, p, 0) for t, p in pending])
            while pending:
                msg = consumer.poll(1)
                if msg is None:
                    continue
                key = msg.topic(), msg.partition()
                n = pending[key]
                offset = seen[n - first]
                end = lengths.get(n, 1)
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        raise KafkaException(msg.error())
                    if offset != end or msg.offset() != end:
                        sys.exit(f"{key} ended at {msg.offset()} after {offset} records, expected {end}")
                    del pending[key]
                else:
                    if offset >= end or msg.offset() != offset or msg.value() != record(n, offset):
                        sys.exit(f"{key} missing, changed or unexpected record at {offset}, got offset {msg.offset()}")
                    seen[n - first] += 1
                    checked += 1
    finally:
        consumer.close()
    print(f"{checked} records in {count} partitions match after restart")


if __name__ == "__main__":
    gc.disable()  # a pause of the client would count as latency of the server
    step, count = sys.argv[1:]
    {"create": create, "spread": spread, "load": load, "restart": restart, "verify": verify}[step](int(count))

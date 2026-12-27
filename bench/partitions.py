"""The client of partitions.sh: one step for each call, against the server at 127.0.0.1:9092.

    python partitions.py create|spread|load|restart COUNT

COUNT partitions are in topics of 1,000 partitions each, the last topic has the rest."""
import gc, os, random, sys, time
from functools import partial
from confluent_kafka import KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

EACH = 1000
RATE, SECONDS, CHOSEN, PRODUCERS = 10_000, 10, 100, 4
VALUE = os.urandom(1024)
# The client gives up as late as it can: partitions.sh decides when a step has taken too long.
CLIENT = {"bootstrap.servers": "127.0.0.1:9092", "socket.timeout.ms": 300_000}
# A record leaves at once, so the client adds no wait of its own to the latency.
PRODUCER = CLIENT | {"acks": "all", "linger.ms": 0, "socket.nagle.disable": True, "message.timeout.ms": 0}


def place(number):
    return f"parts-{number // EACH:05}", number % EACH


def until_readable(client, count):
    """Asks for the metadata until it has all partitions, each with a leader."""
    while True:
        try:
            topics = client.list_topics(timeout=300).topics
            ours = (p for name, topic in topics.items() if name.startswith("parts-") for p in topic.partitions.values())
            if sum(p.leader >= 0 and p.error is None for p in ours) == count:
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
    producer, errors = Producer(PRODUCER), []
    begin = time.perf_counter()
    for number in range(count):
        topic, partition = place(number)
        while True:
            try:
                producer.produce(topic, VALUE, partition=partition, on_delivery=lambda e, _: e and errors.append(e))
                break
            except BufferError:  # the queue of the client is full
                producer.poll(0.1)
        producer.poll(0)
    producer.flush()
    took = time.perf_counter() - begin
    refuse(errors, count)
    print(f"{took:.3f} s until one record in every partition was acknowledged")


def load(count):
    chosen = [place(number) for number in random.Random(1).sample(range(count), min(CHOSEN, count))]
    producers = [Producer(PRODUCER) for _ in range(PRODUCERS)]
    waits, errors, total, late = [], [], RATE * SECONDS, 0

    def reported(error, _, due):
        (errors if error else waits).append(error or time.perf_counter() - due)

    # One record for each partition that does not count: then every producer has its connection and its metadata.
    for i, (topic, partition) in enumerate(chosen):
        producers[i % PRODUCERS].produce(topic, VALUE, partition=partition)
    for producer in producers:
        producer.flush()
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
        i = number % len(chosen)
        topic, partition = chosen[i]
        producers[i % PRODUCERS].produce(topic, VALUE, partition=partition, on_delivery=partial(reported, due=due))
    while len(waits) + len(errors) < total:
        for producer in producers:
            producer.poll(0)
    refuse(errors, total)
    waits.sort()
    median, most, longest = (waits[min(int(total * share), total - 1)] * 1000 for share in (0.5, 0.99, 1))
    print(f"median {median:.2f} ms, 99 % {most:.2f} ms, maximum {longest:.2f} ms, "
          f"{total} records to {len(chosen)} partitions, the client itself was at most {late * 1000:.2f} ms late")


def restart(count, pipe):
    # Ready before the server is killed. The line that comes is the time at which the server was started again.
    begin = float(open(pipe).readline())
    producer, errors = Producer(PRODUCER), []
    until_readable(producer, count)
    readable = time.time() - begin
    topic, partition = place(count - 1)
    producer.produce(topic, VALUE, partition=partition, on_delivery=lambda e, _: e and errors.append(e))
    producer.flush()
    took = time.time() - begin
    refuse(errors, 1)
    print(f"{readable:.3f} s until the metadata of all partitions could be read, "
          f"{took:.3f} s until a record in the last partition was acknowledged")


if __name__ == "__main__":
    gc.disable()  # a pause of the client would count as latency of the server
    step, count, *pipe = sys.argv[1:]
    {"create": create, "spread": spread, "load": load, "restart": restart}[step](int(count), *pipe)

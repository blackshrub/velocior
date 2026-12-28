"""The clients of run.sh: a producer, a group, and a reader that compares everything on the server with what was acknowledged.

    clients.py NAME STEP...      NAME stands in front of every line. The steps, done in turn:

    create         creates the topic
    write=NUMBER   writes this many records more
    group=OFFSET   the group reads on from its position and commits this offset in partition 0, 100 more in partition 1, and so on
    kill=NUMBER    writes, kills the server after this many answers, and goes on writing
    check          reads all records and the committed offsets

Every record is made from its number alone, so each of its parts can be compared. The file "state" keeps from one call to the next what has to be there.
One line for each check, OK or WRONG. Ends with the number of wrong ones, or with 99 if this program broke off.
"""
import os
import pickle
import signal
import sys
import time


def broken(*error):
    sys.__excepthook__(*error)
    os._exit(99)


sys.excepthook = broken
from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition  # noqa: E402
from confluent_kafka.admin import AdminClient, NewTopic  # noqa: E402

work, name, wrong = os.environ["WORK"], sys.argv[1], 0
server, topic, partitions = {"bootstrap.servers": "127.0.0.1:9092"}, "orders", 6
# known: the number of the record at each (partition, offset). doubt: the numbers that were sent and got no answer. places: the committed offsets.
state = {"next": 1, "known": {}, "doubt": set(), "places": [0] * partitions}
if os.path.exists(f"{work}/state"):
    with open(f"{work}/state", "rb") as file:
        state = pickle.load(file)


def say(right, text):
    global wrong
    wrong += not right
    print(f"{'OK' if right else 'WRONG':6} {name}: {text}", flush=True)


def record(number):
    return {"partition": number % partitions, "key": b"order %d" % number, "value": (b"%d " % number) * (10 + number % 40),
            "headers": [("check", b"%d" % (number * 7))], "timestamp": 1_767_225_600_000 + number}


def parts(message):
    return {"partition": message.partition(), "key": message.key(), "value": message.value(), "headers": message.headers(), "timestamp": message.timestamp()[1]}


def create():
    # The timestamps are older than the usual retention.
    admin = AdminClient(server)  # with a name, because the request ends with its client
    admin.create_topics([NewTopic(topic, partitions, 1, config={"retention.ms": "-1"})])[topic].result(10)


def write(amount, kill_at=None):
    known, first, answers, taken, killed = state["known"], state["next"], 0, 0, False

    def answered(error, message):
        nonlocal answers, taken, killed
        answers += 1
        if error:
            return
        place = message.partition(), message.offset()
        taken += place in known
        known[place] = int(message.value().split()[0])
        if answers == kill_at:
            with open(f"{work}/server.pid") as file:
                os.kill(int(file.read()), signal.SIGKILL)
            killed = True

    # Small batches, so that the server always has some to work on, also at the moment of the kill.
    producer = Producer(server | {"enable.idempotence": True, "acks": "all", "message.timeout.ms": 20000, "batch.num.messages": 100})
    for number in range(first, first + amount):
        producer.produce(topic, on_delivery=answered, **record(number))
        producer.poll(0)
        while number - first - answers > 5000 and not killed:
            producer.poll(0.01)
    producer.flush(1 if killed else 30)  # after the kill: the answers that had already arrived
    producer.purge()
    producer.flush(10)
    state["next"] = number + 1
    state["doubt"] = set(range(first, number + 1)) - set(known.values())
    sent, open_ = number + 1 - first, len(state["doubt"])
    text = f"{sent - open_:,} of {sent:,} new records acknowledged, {taken:,} of them at an offset that was taken"
    if kill_at:
        say(killed and open_ and not taken, f"killed while a producer writes, {text}")
    else:
        say(not open_ and not taken, text)


def kill(answers):
    # Up to 5,000 records wait for their answer. With fewer answers than that the kill can come while the server still works on the others.
    write(15_000, answers)


def group(offset):
    begin, end = state["places"], [offset + 100 * partition for partition in range(partitions)]
    wanted, got = [list(range(*ends)) for ends in zip(begin, end)], [[] for _ in range(partitions)]
    member = Consumer(server | {"group.id": "readers", "auto.offset.reset": "earliest", "enable.auto.commit": False})
    member.subscribe([topic])
    until = time.monotonic() + 15
    while any(len(some) < len(all_) for some, all_ in zip(got, wanted)) and time.monotonic() < until:
        for message in member.consume(500, 0.5):
            if not message.error():
                got[message.partition()].append(message.offset())
    member.commit(offsets=[TopicPartition(topic, partition, place) for partition, place in enumerate(end)], asynchronous=False)
    member.close()
    state["places"] = end
    say([some[:len(all_)] for some, all_ in zip(got, wanted)] == wanted, f"the group reads on from {begin} and commits {end}")


def check():
    known, doubt = state["known"], {record(number)["value"]: number for number in state["doubt"]}
    acknowledged, sent = len(known), len(doubt)
    reader = Consumer(server | {"group.id": "readers", "auto.offset.reset": "earliest", "enable.auto.commit": False, "enable.partition.eof": True})
    places = [place.offset for place in reader.committed([TopicPartition(topic, partition) for partition in range(partitions)], timeout=10)]
    reader.assign([TopicPartition(topic, partition, 0) for partition in range(partitions)])
    found, different, more, reading, last = set(), 0, 0, set(range(partitions)), time.monotonic()
    while reading and time.monotonic() < last + 10:
        for message in reader.consume(1000, 1):
            place = message.partition(), message.offset()
            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    reading.discard(message.partition())
                continue
            last = time.monotonic()
            if place not in known and message.value() in doubt:
                known[place] = doubt.pop(message.value())
            if place not in known:
                more += 1
                continue
            found.add(place)
            different += parts(message) != record(known[place])
    reader.close()
    missing = len(known) - len(found)
    text = f"of {acknowledged:,} acknowledged records {missing:,} are missing and {different:,} are different, {more:,} are too many"
    text += f", {sent - len(doubt):,} of {sent:,} without an answer are there" if sent else ""
    text += f", the end of {len(reading)} partitions was not reached" if reading else ""
    say(not (missing or different or more or reading), text)
    say(places == state["places"], f"the group stands at {places}, it committed {state['places']}")
    state["doubt"] = set()  # what is not there now must not come later


for step in sys.argv[2:]:
    what, _, amount = step.partition("=")
    {"create": create, "write": write, "group": group, "kill": kill, "check": check}[what](*[int(amount)] if amount else [])
with open(f"{work}/state", "wb") as file:
    pickle.dump(state, file)
sys.exit(wrong)

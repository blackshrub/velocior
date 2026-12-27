"""confluent-kafka, which is librdkafka in C underneath."""
import time
import confluent_kafka as kafka
from confluent_kafka.admin import AdminClient, NewTopic
from story import EACH, FIRST, KINDS, MORE, PARTITIONS, Seen, Story, record

story = Story("confluent-kafka", kafka.__version__)
servers = {"bootstrap.servers": story.address}
reader = servers | {"group.id": story.group, "auto.offset.reset": "earliest"}
admin = AdminClient(servers)


def write(numbers, **more):
    producer, failed = kafka.Producer(servers | more), []
    for n in numbers:
        key, value, headers = record(n)
        producer.produce(story.topic, value, key, headers=headers, on_delivery=lambda error, _: error and failed.append(error))
        producer.poll(0)
    assert producer.flush(30) == 0 and not failed, failed[:1]


def take(consumer, seen, member=0, members=1):
    while seen.on():
        message = consumer.poll(0.1)
        if message is not None:
            assert not message.error(), message.error()
            seen.add(member, message.key(), message.value(), message.headers())
            time.sleep(seen.pace(members))


def member(seen, number, members):
    consumer = kafka.Consumer(reader)
    consumer.subscribe([story.topic], on_assign=lambda consumer, partitions: seen.begin(number))
    take(consumer, seen, number, members)
    try:
        consumer.commit(asynchronous=False)
    except kafka.KafkaException as error:
        if error.args[0].code() != kafka.KafkaError._NO_OFFSET:  # Nothing is left to confirm: it also does that by itself, every five seconds.
            raise
    consumer.close()


def lag():
    consumer = kafka.Consumer(reader)
    positions = consumer.committed([kafka.TopicPartition(story.topic, p) for p in range(PARTITIONS)], 10)
    behind = sum(consumer.get_watermark_offsets(p, 10)[1] - max(p.offset, 0) for p in positions)
    consumer.close()
    return behind


story.step("make a topic")
[made.result(10) for made in admin.create_topics([NewTopic(story.topic, PARTITIONS, 1)]).values()]
while story.topic not in (topics := admin.list_topics(timeout=10).topics) or len(topics[story.topic].partitions) != PARTITIONS:
    time.sleep(0.05)  # Kafka shows a new topic a moment after it says that it is made.
story.step("write")
write(story.next(FIRST))
for kind in KINDS:
    story.step(f"write {kind}")
    write(story.next(EACH), **{"compression.type": kind})
story.step("read in a group of two")
story.read(range(story.written), 2, member)
story.step("go on where the group was")
moment = story.moment()
write(more := story.next(MORE))
assert lag() == MORE, lag()
story.read(more, 1, member)
assert lag() == 0, lag()
story.step("read from a time on")
consumer = kafka.Consumer(servers | {"group.id": story.group + ".time"})
consumer.assign(consumer.offsets_for_times([kafka.TopicPartition(story.topic, p, moment) for p in range(PARTITIONS)], 10))
take(consumer, seen := Seen(more))
seen.check(1)
consumer.close()
story.step("delete the topic")
[gone.result(10) for gone in admin.delete_topics([story.topic]).values()]
while story.topic in admin.list_topics(timeout=10).topics:
    time.sleep(0.05)
story.step("passed")

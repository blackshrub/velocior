"""kafka-python, all of it in Python."""
import time
import kafka
from kafka.admin import KafkaAdminClient, NewTopic
from story import EACH, FIRST, KINDS, MORE, PARTITIONS, Seen, Story, record

story = Story("kafka-python", kafka.__version__)
servers = {"bootstrap_servers": story.address}
partitions = [kafka.TopicPartition(story.topic, p) for p in range(PARTITIONS)]
admin = KafkaAdminClient(**servers)


def write(numbers, **more):
    producer = kafka.KafkaProducer(**servers, **more)
    sent = []
    for n in numbers:
        key, value, headers = record(n)
        sent.append(producer.send(story.topic, value, key, headers))
    producer.flush()
    [one.get(30) for one in sent]
    producer.close()


def take(consumer, seen, member=0, members=1):
    while seen.on():
        for messages in consumer.poll(100, max_records=1).values():
            [seen.add(member, m.key, m.value, list(m.headers)) for m in messages]
            time.sleep(seen.pace(members))


def member(seen, number, members):
    consumer = kafka.KafkaConsumer(story.topic, group_id=story.group, auto_offset_reset="earliest", **servers)
    take(consumer, seen, number, members)
    consumer.commit()
    consumer.close()


def lag():
    consumer = kafka.KafkaConsumer(group_id=story.group, **servers)
    behind = sum(end - (consumer.committed(p) or 0) for p, end in consumer.end_offsets(partitions).items())
    consumer.close()
    return behind


story.step("make a topic")
admin.create_topics([NewTopic(story.topic, PARTITIONS, 1)])
while len(admin.describe_topics([story.topic])[0]["partitions"]) != PARTITIONS:
    time.sleep(0.05)  # Kafka shows a new topic a moment after it says that it is made.
story.step("write")
write(story.next(FIRST))
for kind in KINDS:
    story.step(f"write {kind}")
    write(story.next(EACH), compression_type=kind)
story.step("read in a group of two")
story.read(range(story.written), 2, member)
story.step("go on where the group was")
moment = story.moment()
write(more := story.next(MORE))
assert lag() == MORE, lag()
story.read(more, 1, member)
assert lag() == 0, lag()
story.step("read from a time on")
consumer = kafka.KafkaConsumer(**servers)
consumer.assign(partitions)
for p, found in consumer.offsets_for_times({p: moment for p in partitions}).items():
    consumer.seek(p, found.offset) if found else consumer.seek_to_end(p)
take(consumer, seen := Seen(more))
seen.check(1)
consumer.close()
story.step("delete the topic")
admin.delete_topics([story.topic])
while story.topic in admin.list_topics():
    time.sleep(0.05)
story.step("passed")

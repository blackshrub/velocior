"""aiokafka, for programs with asyncio."""
import asyncio
import aiokafka
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from story import EACH, FIRST, KINDS, MORE, PARTITIONS, Seen, Story, record

story = Story("aiokafka", aiokafka.__version__)
servers = {"bootstrap_servers": story.address}
partitions = [aiokafka.TopicPartition(story.topic, p) for p in range(PARTITIONS)]


async def write(numbers, **more):
    async with aiokafka.AIOKafkaProducer(**servers, **more) as producer:
        sent = []
        for n in numbers:
            key, value, headers = record(n)
            sent.append(await producer.send(story.topic, value, key, headers=headers))
        await asyncio.gather(*sent)


async def take(consumer, seen, member=0, members=1):
    while seen.on():
        for messages in (await consumer.getmany(timeout_ms=100, max_records=1)).values():
            [seen.add(member, m.key, m.value, list(m.headers)) for m in messages]
            await asyncio.sleep(seen.pace(members))


async def read(numbers, members):
    async def member(number):
        async with aiokafka.AIOKafkaConsumer(story.topic, group_id=story.group, auto_offset_reset="earliest", **servers) as consumer:
            await take(consumer, seen, number, members)
            await consumer.commit()

    seen = Seen(numbers)
    await asyncio.gather(*[member(number) for number in range(members)])
    seen.check(members)


async def main():
    admin = AIOKafkaAdminClient(**servers)
    await admin.start()

    async def lag():
        async with aiokafka.AIOKafkaConsumer(**servers) as consumer:
            ends = await consumer.end_offsets(partitions)
        positions = await admin.list_consumer_group_offsets(story.group)
        return sum(end - (positions[p].offset if p in positions else 0) for p, end in ends.items())

    story.step("make a topic")
    await admin.create_topics([NewTopic(story.topic, PARTITIONS, 1)])
    while len((await admin.describe_topics([story.topic]))[0]["partitions"]) != PARTITIONS:
        await asyncio.sleep(0.05)  # Kafka shows a new topic a moment after it says that it is made.
    story.step("write")
    await write(story.next(FIRST))
    for kind in KINDS:
        story.step(f"write {kind}")
        await write(story.next(EACH), compression_type=kind)
    story.step("read in a group of two")
    await read(range(story.written), 2)
    story.step("go on where the group was")
    moment = story.moment()
    await write(more := story.next(MORE))
    assert (behind := await lag()) == MORE, behind
    await read(more, 1)
    assert (behind := await lag()) == 0, behind
    story.step("read from a time on")
    async with aiokafka.AIOKafkaConsumer(**servers) as consumer:
        consumer.assign(partitions)
        for p, found in (await consumer.offsets_for_times({p: moment for p in partitions})).items():
            consumer.seek(p, found.offset) if found else await consumer.seek_to_end(p)
        await take(consumer, seen := Seen(more))
        seen.check(1)
    story.step("delete the topic")
    await admin.delete_topics([story.topic])
    while story.topic in await admin.list_topics():
        await asyncio.sleep(0.05)
    await admin.close()
    story.step("passed")


asyncio.run(main())

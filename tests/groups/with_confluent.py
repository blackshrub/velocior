"""The console consumer with librdkafka: prints the records of a topic from where the group is, and after COUNT of them it commits and closes.
Without COUNT it goes on. An error that comes instead of a record ends it, and so does a fatal one.

    with_confluent.py SERVER TOPIC PROTOCOL GROUP [COUNT]
"""
import itertools
import sys

from confluent_kafka import Consumer, KafkaException

server, topic, protocol, group, *count = sys.argv[1:]
client = Consumer({"bootstrap.servers": server, "group.protocol": protocol, "group.id": group, "auto.offset.reset": "earliest"})
client.subscribe([topic])
for _ in range(int(count[0])) if count else itertools.count():
    while (message := client.poll(0.1)) is None:
        pass
    if message.error():
        raise KafkaException(message.error())
    print(message.value().decode(), flush=True)
client.close()

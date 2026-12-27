"""What the console tools do, with librdkafka: writes the lines of standard input into a topic, or reads 1,000 records and prints them.
The first error ends it, with its name.

    with_confluent.py producer|consumer TOPIC MECHANISM USER PASSWORD
"""
import sys

from confluent_kafka import Consumer, Producer

what, topic, mechanism, user, password = sys.argv[1:]
errors = []
settings = {
    "bootstrap.servers": "127.0.0.1:9093",
    "security.protocol": "SASL_SSL",
    "ssl.ca.location": "cert.pem",
    "sasl.mechanism": mechanism,
    "sasl.username": user,
    "sasl.password": password,
    "error_cb": errors.append,
}


def go_on():
    if errors:
        sys.exit(f"{errors[0].name()}: {errors[0].str()}")


def delivered(error, _):
    if error:
        errors.append(error)


if what == "producer":
    client = Producer(settings)
    for line in sys.stdin:
        client.produce(topic, line.rstrip("\n"), on_delivery=delivered)
    while len(client):
        client.poll(0.1)
        go_on()
else:
    client = Consumer(settings | {"group.id": topic, "auto.offset.reset": "earliest"})
    client.subscribe([topic])
    for _ in range(1000):
        while not (message := client.poll(0.1)):
            go_on()
        if message.error():
            errors.append(message.error())
            go_on()
        print(message.value().decode())
    client.close()

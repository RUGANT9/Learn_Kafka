import json
from confluent_kafka import Consumer, KafkaException

BOOTSTRAP = "localhost:29092"
TOPIC = "demo-topic"
GROUP = "demo-group-1"  # start a second process with the SAME group to share partitions

c = Consumer({
    "bootstrap.servers": BOOTSTRAP,
    "group.id": GROUP,
    "auto.offset.reset": "earliest",      # start from beginning if no committed offset
    "enable.auto.commit": True            # we’ll let Kafka auto-commit for this demo
})

c.subscribe([TOPIC])

try:
    print("🟢 Listening… Ctrl+C to stop")
    while True:
        msg = c.poll(1.0)                 # long-poll up to 1s
        if msg is None:
            continue
        if msg.error():
            raise KafkaException(msg.error())
        key = msg.key().decode() if msg.key() else None
        val = json.loads(msg.value())
        print(f"📥 {msg.topic()}[{msg.partition()}] off={msg.offset()} key={key} value={val}")
finally:
    c.close()

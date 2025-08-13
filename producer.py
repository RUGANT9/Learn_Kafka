import json, time, random
from confluent_kafka import Producer

BOOTSTRAP = "localhost:29092"
TOPIC = "demo-topic"

p = Producer({"bootstrap.servers": BOOTSTRAP})

def on_delivery(err, msg):
    if err:
        print("❌ Delivery failed:", err)
    else:
        print(f"✅ Produced to {msg.topic()}[{msg.partition()}] @ offset {msg.offset()} | key={msg.key()}")

# send 10 messages: half without key (round-robin), half with key (sticky per key)
for i in range(10):
    # no key → roughly round-robin across partitions
    payload = {"type": "no-key", "i": i, "ts": time.time()}
    p.produce(TOPIC, value=json.dumps(payload).encode(), callback=on_delivery)
    p.poll(0)

print("---- now send with keys (A/B) so you can see stable partitioning ----")
for i in range(10, 20):
    key = random.choice(["A","B"]).encode()
    payload = {"type": "with-key", "i": i, "key": key.decode(), "ts": time.time()}
    p.produce(TOPIC, key=key, value=json.dumps(payload).encode(), callback=on_delivery)
    p.poll(0)

p.flush(10)

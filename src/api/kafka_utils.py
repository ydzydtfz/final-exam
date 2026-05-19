from kafka import KafkaProducer, KafkaConsumer
import json

_producer = None

def get_producer():
    global _producer
    if _producer is None:
        _producer = KafkaProducer(
            bootstrap_servers='localhost:9092',
            key_serializer=lambda k: k.encode('utf-8'),
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            acks='all',
            retries=5
        )
    return _producer

def get_latest(topic, key=None):
    c = KafkaConsumer(topic, bootstrap_servers='localhost:9092',
                      auto_offset_reset='latest', enable_auto_commit=False,
                      consumer_timeout_ms=1000)
    partitions = c.assignment()
    if not partitions:
        c.poll(timeout_ms=1000)
        partitions = c.assignment()
    if not partitions:
        return None
    for p in partitions:
        c.seek_to_end(p)
        offset = c.position(p) - 1
        if offset >= 0:
            c.seek(p, offset)
    records = c.poll(timeout_ms=1000)
    latest = None
    for tp, msgs in records.items():
        for msg in msgs:
            if key is None or msg.key.decode() == key:
                latest = msg
    c.close()
    if latest:
        return json.loads(latest.value.decode())
    return None

#!/usr/bin/env python3
import json
import argparse
import time
import random
from datetime import datetime, timezone
from kafka import KafkaProducer

ranges = {
    "temperature": {"unit": "C", "low": 15.0, "high": 45.0},
    "humidity": {"unit": "%", "low": 30.0, "high": 95.0},
    "pressure": {"unit": "hPa", "low": 980.0, "high": 1040.0}
}
anom_vals = {
    "temperature": (50.0, 60.0),
    "humidity": (98.0, 100.0),
    "pressure": (970.0, 1050.0)
}

def gen_event(sensor, source, p_anom=0.1):
    cfg = ranges[sensor]
    is_anom = random.random() < p_anom
    if is_anom:
        lo, hi = anom_vals[sensor]
        val = round(random.uniform(lo, hi), 1)
    else:
        val = round(random.uniform(cfg["low"], cfg["high"]), 1)
    ts = datetime.now(timezone.utc).isoformat(timespec='seconds') + "Z"
    return {
        "sensor": sensor,
        "value": val,
        "unit": cfg["unit"],
        "timestamp": ts,
        "source": source,
        "anomaly": is_anom
    }

def main():
    p = argparse.ArgumentParser()
    p.add_argument("-count", type=int, default=100)
    p.add_argument("-rate", type=float, default=10.0)
    p.add_argument("-source", type=str, default="site-A-rack-12")
    args = p.parse_args()
    prod = KafkaProducer(
        bootstrap_servers="localhost:9092",
        key_serializer=lambda k: k.encode('utf-8'),
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        acks='all',
        retries=5,
        max_in_flight_requests_per_connection=1,
        linger_ms=100,
        batch_size=16384
    )
    topic = "sensor-events"
    print(f"Sending {args.count} events...")
    start = time.time()
    for i in range(args.count):
        sensor = random.choice(list(ranges.keys()))
        ev = gen_event(sensor, args.source)
        prod.send(topic, key=sensor, value=ev)
        if (i+1) % 50 == 0:
            print(f"Sent {i+1} events")
        time.sleep(1.0 / args.rate)
    prod.flush()
    prod.close()
    print(f"Done. {args.count} events in {time.time()-start:.2f}s")

if __name__ == "__main__":
    main()

"""Simulate cold-room sensors, including the awkward behaviour of real networks.

  CR-M118 (Nakuru)   fails: climbs to about 9.4 C, then recovers  -> one alert
  CR-N204 (Nairobi)  door left open for 60 s                       -> no alert
  CR-K304 (Kericho)  offline for 2 minutes, then uploads backlog   -> nothing lost
All devices also send some out-of-order, very late and duplicate events.
Only CR-M118 comes from the course page; the other two devices are invented.
"""
import argparse
import heapq
import json
import random
import time
import uuid
from datetime import datetime

from kafka import KafkaProducer

import config
from store import EAT

DEVICES = {"CR-M118": "Nakuru", "CR-N204": "Nairobi", "CR-K304": "Kericho"}


def temperature(device, t, a, rng):
    base = 4.0
    if device == "CR-M118" and a.breach_after <= t < a.breach_after + a.breach_for:
        base = min(9.4, 4.0 + (t - a.breach_after) * 0.2)
    if device == "CR-N204" and 90 <= t < 150:
        base = 8.8
    return round(base + rng.uniform(-0.3, 0.3), 2)


def delivery_delay(device, t, rng):
    if device == "CR-K304" and 120 <= t < 240:
        return 240 - t + (t - 120) / 1000       # held on the device, sent in order
    r = rng.random()
    if r < 0.01:
        return rng.uniform(370, 420)            # always past its window + lateness
    if r < 0.06:
        return rng.uniform(3, 20)               # out of order, still accepted
    return 0


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--minutes", type=float, default=15)
    p.add_argument("--interval", type=float, default=2, help="seconds between readings")
    p.add_argument("--breach-after", type=float, default=60)
    p.add_argument("--breach-for", type=float, default=480)
    p.add_argument("--seed", type=int, default=7)
    a = p.parse_args()
    rng = random.Random(a.seed)
    producer = KafkaProducer(
        bootstrap_servers=config.BOOTSTRAP, acks="all", retries=10,
        key_serializer=str.encode, value_serializer=lambda v: json.dumps(v).encode())

    began, tick, queue, seq, sent = time.time(), 0, [], 0, 0
    print(f"Sending to '{config.TOPIC}' for {a.minutes:g} minutes. Ctrl+C to stop.", flush=True)
    try:
        while (now := time.time()) < began + a.minutes * 60:
            while began + (tick + 1) * a.interval <= now + a.interval:
                for device, branch in DEVICES.items():
                    # Random offset, so sensors never tick in step with the dashboard's
                    # refresh. In step, every event would show the same latency.
                    t = (tick + rng.random()) * a.interval
                    event = {"event_id": str(uuid.uuid4()), "device_id": device, "branch": branch,
                             "event_time": datetime.fromtimestamp(began + t, EAT).isoformat(),
                             "temp_c": temperature(device, t, a, rng)}
                    due = began + t + delivery_delay(device, t, rng)
                    for _ in range(2 if rng.random() < 0.01 else 1):      # 1% duplicates
                        heapq.heappush(queue, (due, seq, event))
                        seq += 1
                tick += 1
            while queue and queue[0][0] <= now:
                _, _, event = heapq.heappop(queue)
                # Key by device: Kafka keeps order only within a partition.
                producer.send(config.TOPIC, key=event["device_id"], value={**event, "sent_at": time.time()})
                sent += 1
            producer.flush()
            time.sleep(0.05)
    except KeyboardInterrupt:
        pass
    finally:
        producer.close()
        print(f"Sent {sent} messages; {len(queue)} delayed ones were still waiting.")


if __name__ == "__main__":
    main()

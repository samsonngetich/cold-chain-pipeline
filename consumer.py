"""Read events, update windows, raise alerts. Safe to kill and restart at any time.

python consumer.py            normal running, resumes from the saved offset
python consumer.py --replay   rebuild an empty database from the first stored event,
                              without sending old alerts again, then exit
"""
import argparse

from kafka import KafkaConsumer, TopicPartition
from kafka.consumer.subscription_state import ConsumerRebalanceListener
from kafka.errors import KafkaError

import config
import notify
import store


class ShowOffsets(ConsumerRebalanceListener):
    def __init__(self, consumer):
        self.consumer = consumer

    def on_partitions_revoked(self, revoked):
        pass

    def on_partitions_assigned(self, assigned):
        for tp in sorted(assigned):
            at = self.consumer.committed(tp)
            print(f"partition {tp.partition}: " +
                  ("no saved offset, starting at the beginning" if at is None
                   else f"RESUMING from saved offset {at}"), flush=True)


def to_batch(polled):
    return [(f"{tp.topic}-{tp.partition}-{m.offset}", m.value)
            for tp, msgs in polled.items() for m in msgs]


def run(db):
    consumer = KafkaConsumer(
        bootstrap_servers=config.BOOTSTRAP, group_id=config.GROUP,
        enable_auto_commit=False,          # offsets are committed only after the database
        auto_offset_reset="earliest", max_poll_records=200,
        session_timeout_ms=10000, heartbeat_interval_ms=3000)
    consumer.subscribe([config.TOPIC], listener=ShowOffsets(consumer))
    print(f"Consuming '{config.TOPIC}' as group '{config.GROUP}'. Ctrl+C to stop.", flush=True)
    try:
        while True:
            polled = consumer.poll(timeout_ms=500)
            if polled:
                counts = store.process_batch(db, to_batch(polled))
                try:
                    consumer.commit()
                except KafkaError as err:
                    # Safe to carry on: the data is stored, and a repeat would be ignored.
                    print(f"Offset not saved, the next commit will cover it: {err!r}", flush=True)
                offsets = {tp.partition: msgs[-1].offset + 1 for tp, msgs in polled.items()}
                print(f"{counts} offsets {offsets}", flush=True)
            notify.send_pending(db)
    except KeyboardInterrupt:
        print("Stopping.")
    finally:
        consumer.close()


def replay(db):
    """Read the topic from the start without joining the group or moving its offsets.

    The normal consumer later continues from its own saved offset, and any overlap
    is ignored because the event_ids are already stored.
    """
    if db.execute("SELECT 1 FROM readings LIMIT 1").fetchone():
        raise SystemExit("Replay needs an empty database. Rename coldchain.db first, then try again.")
    consumer = KafkaConsumer(bootstrap_servers=config.BOOTSTRAP, enable_auto_commit=False,
                             fetch_max_wait_ms=50)
    partitions = [TopicPartition(config.TOPIC, p)
                  for p in sorted(consumer.partitions_for_topic(config.TOPIC) or [])]
    if not partitions:
        raise SystemExit(f"Topic '{config.TOPIC}' does not exist.")
    consumer.assign(partitions)
    for tp, offset in consumer.beginning_offsets(partitions).items():
        consumer.seek(tp, offset)
    ends = consumer.end_offsets(partitions)
    print("REPLAY: reading from the first stored event, alerts muted.", flush=True)
    while any(consumer.position(tp) < ends[tp] for tp in partitions):
        polled = consumer.poll(timeout_ms=500)
        if polled:
            print(store.process_batch(db, to_batch(polled)), flush=True)
    db.execute("UPDATE alerts SET send_status='REPLAY' WHERE send_status='PENDING'")
    consumer.close()
    print("Replay finished. Start the consumer normally: python consumer.py")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--replay", action="store_true")
    args = p.parse_args()
    db = store.connect()
    try:
        replay(db) if args.replay else run(db)
    finally:
        db.close()


if __name__ == "__main__":
    main()

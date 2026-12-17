# Ops note: cold-chain streaming pipeline

**Purpose.** The pipeline alerts staff when a cold room stays above 8 °C for five minutes, so they can act before stock spoils. Only this decision needs streaming. Weekly and monthly reports can stay in batch.

## If the broker fails

The dashboard shows a warning after 30 seconds without new data. No alerts are sent while Redpanda is down, so branch staff must check the cold-room thermometers by hand. To recover, run `docker compose up -d` and check `docker compose logs redpanda`. Stored events are kept on a Docker volume. Events sent during a long outage could be lost, so real sensors would need their own storage.

## If the consumer fails

New events wait in the broker until the consumer restarts. I killed the consumer while data was still arriving and restarted it at 13:03:56. It resumed from offsets 227, 224 and 222, then stored the 53 waiting readings in its first batch. The database is saved before the offset, so a crash can cause repeats but not loss. Repeats are ignored because every event has a unique ID.

## Replay strategy

1. Fix the bug, stop the consumer and rename `coldchain.db` to keep the old results.
2. Run `python consumer.py --replay`. It rebuilds the results without sending old alerts again.
3. Compare the new results with the old ones, then start the consumer normally.

Replay only reaches as far back as the topic's retention period. I kept it at 7 days because a manager who reviews the results every week would find a mistake while the events are still available. If reviews were monthly, I would increase it to at least 35 days.

## Latency and late data

For events sent on time, p50 was 1.13 s and p95 was 2.03 s with the dashboard visible. In an earlier run, with the dashboard hidden part of the time, p95 was 46.18 s, probably because browsers slow down hidden tabs. Staff should rely on alerts, which do not depend on the browser.

Each window stays open for 60 extra seconds to accept late readings. One cold room was offline for two minutes, and all 60 of its delayed readings were stored in the correct windows.

## Known limits

- There is one broker and one copy of the data. Production needs at least three brokers.
- I tested a consumer crash, but not a broker outage.
- A silent sensor shows on the dashboard but does not send an alert.
- Alerts went to the console. Real SMS still needs to be set up and tested.

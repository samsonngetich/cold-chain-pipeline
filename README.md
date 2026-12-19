# Real-time cold-chain pipeline (Lab 3, Track B)

**Student:** Samson Ngetich, SCT221-D1-0067/2023

**GitHub:** [samsonngetich](https://github.com/samsonngetich) · [Repository](https://github.com/samsonngetich/cold-chain-pipeline)

Simulated cold-room sensors → Redpanda (Kafka API) → Python consumer → SQLite → Streamlit dashboard and SMS alert.

![Architecture](docs/architecture.png)

## Set up

Needs Python 3.10+ and Docker Desktop.

```
python -m venv .venv
.venv\Scripts\activate            # Windows (Linux/macOS: source .venv/bin/activate)
pip install -r requirements.txt
pytest -q

docker compose up -d
docker exec redpanda rpk topic create cold_chain --partitions 3
```

If the topic command fails, wait ten seconds for the broker to start and repeat it.

## Run

Use three terminals, each with the virtual environment active. Open the dashboard first and keep it visible, because latency is only measured while it is open.

```
streamlit run dashboard.py
python consumer.py
python producer.py --minutes 15
```

| About when | What you should see                                                    |
| ---------- | ---------------------------------------------------------------------- |
| 1.5 min    | CR-N204 goes above 8 °C for one minute. No alert: a door was left open |
| 2–4 min    | CR-K304 shows SILENT, then its backlog fills in                        |
| 6.5 min    | CR-M118 alert after five minutes above 8 °C                            |
| 9 min      | CR-M118 recovers and the alert resolves                                |

## Prove it

- **Latency:** `python latency_report.py` prints the p50/p95 table.
- **Offset recovery:** while the producer runs, hard-kill the consumer. On Windows, find its process ID with `Get-CimInstance Win32_Process -Filter "name='python.exe'" | Select ProcessId,CommandLine` and run `taskkill /F /PID <id>` (Linux/macOS: `kill -9 <id>`). Wait 20 seconds and start it again. It prints `RESUMING from saved offset ...`; this can take about 10 seconds while the broker drops the dead consumer.
- **Replay:** stop the consumer, rename `coldchain.db`, close the dashboard, then run `python consumer.py --replay`. It exits when finished; start the normal consumer again afterwards.
- **Real SMS (sandbox):** copy `.env.example` to `.env` and add your Africa's Talking sandbox key and phone number. Open the sandbox simulator with that number to see the message. Without a key, alerts go to the console and `alerts.log`.

To start again from nothing: `docker compose down -v`, then delete `coldchain.db*` and `alerts.log`.

## Design choices

| Choice                                    | Why                                                                          |
| ----------------------------------------- | ---------------------------------------------------------------------------- |
| Event-time windows                        | A reading belongs to when it was taken, not when the network delivered it    |
| 60 s allowed lateness                     | Absorbs normal mobile-network delay; a longer wait would close windows later |
| Watermark per device                      | One offline room neither blocks the others nor loses its backlog             |
| Alert on readings, not the window average | An average can hide a breach that spans two windows                          |
| Database first, then offset               | A crash causes repeats, never loss; `event_id` removes the repeats           |
| Key = `device_id`                         | Kafka orders events only within a partition                                  |

Latency runs from `event_time` to the moment the dashboard server has built the refresh containing that event. Browser drawing time is not included. All clocks are on one computer, so there is no clock skew; real sensors would need NTP.

Only CR-M118 in Nakuru comes from the lab page. The other devices are made up.

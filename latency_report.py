"""Print the end-to-end latency table (event_time -> dashboard) as Markdown."""
import math

import store


def percentile(values, q):
    """Nearest-rank percentile."""
    v = sorted(values)
    return v[max(0, math.ceil(q / 100 * len(v)) - 1)]


def main():
    rows = store.connect().execute("SELECT * FROM readings WHERE displayed_at>0").fetchall()
    if not rows:
        raise SystemExit("No displayed events. Keep the dashboard open in a browser while the producer runs.")
    prompt = [r for r in rows if r["sent_at"] - r["event_time"] <= 1]
    delayed = [r for r in rows if r["sent_at"] - r["event_time"] > 1]
    lines = [("End to end, events sent on time", prompt, "event_time", "displayed_at"),
             ("End to end, deliberately delayed events", delayed, "event_time", "displayed_at"),
             ("End to end, all events", rows, "event_time", "displayed_at"),
             ("Stage 1: sent -> stored", rows, "sent_at", "committed_at"),
             ("Stage 2: stored -> dashboard", rows, "committed_at", "displayed_at")]
    print("| Measure | Events | p50 (s) | p95 (s) |\n|---|---:|---:|---:|")
    for name, rs, a, b in lines:
        if rs:
            d = [r[b] - r[a] for r in rs]
            print(f"| {name} | {len(rs)} | {percentile(d, 50):.2f} | {percentile(d, 95):.2f} |")


if __name__ == "__main__":
    main()

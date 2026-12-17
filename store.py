"""Stream logic and storage.

All state lives in SQLite, so a crashed consumer loses nothing. Each batch is one
database transaction, and the Kafka offset is committed only after it. A crash in
between means Kafka sends the batch again; the event_id primary key ignores the
repeats, so nothing is counted twice.
"""
import json
import math
import sqlite3
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone

import config

EAT = timezone(timedelta(hours=3))

SCHEMA = """
CREATE TABLE IF NOT EXISTS readings(
  event_id TEXT PRIMARY KEY, device_id TEXT NOT NULL, branch TEXT NOT NULL,
  event_time REAL NOT NULL, temp_c REAL NOT NULL, is_late INTEGER NOT NULL,
  sent_at REAL NOT NULL, committed_at REAL NOT NULL,
  displayed_at REAL);                -- NULL: not shown yet, 0: predates the dashboard
CREATE INDEX IF NOT EXISTS ix_readings ON readings(device_id, event_time);
CREATE INDEX IF NOT EXISTS ix_undisplayed ON readings(committed_at) WHERE displayed_at IS NULL;
CREATE TABLE IF NOT EXISTS devices(
  device_id TEXT PRIMARY KEY, branch TEXT NOT NULL, max_event_time REAL NOT NULL);
CREATE TABLE IF NOT EXISTS windows(
  device_id TEXT, window_start REAL, window_end REAL, avg_temp REAL, max_temp REAL,
  n INTEGER, status TEXT, updated_at REAL, PRIMARY KEY(device_id, window_start));
CREATE TABLE IF NOT EXISTS alerts(
  id INTEGER PRIMARY KEY, device_id TEXT, branch TEXT, breach_start REAL,
  detected_event_time REAL, temp_c REAL, created_at REAL, resolved_at REAL,
  send_status TEXT DEFAULT 'PENDING', channel TEXT, attempts INTEGER DEFAULT 0,
  last_attempt REAL DEFAULT 0, sent_at REAL);
CREATE UNIQUE INDEX IF NOT EXISTS one_open_alert ON alerts(device_id) WHERE resolved_at IS NULL;
CREATE TABLE IF NOT EXISTS dead_letters(
  src TEXT PRIMARY KEY, payload TEXT, reason TEXT, at REAL);
"""


def connect(path=None):
    db = sqlite3.connect(path or config.DB_PATH, timeout=15, isolation_level=None,
                         check_same_thread=False)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA journal_mode=WAL")
    db.executescript(SCHEMA)
    return db


@contextmanager
def transaction(db):
    db.execute("BEGIN IMMEDIATE")
    try:
        yield
        db.execute("COMMIT")
    except BaseException:
        db.execute("ROLLBACK")
        raise


def eat(ts):
    return datetime.fromtimestamp(ts, EAT).strftime("%Y-%m-%d %H:%M:%S")


def parse(raw, now):
    """Return a clean event, or raise ValueError so it goes to dead_letters."""
    try:
        e = json.loads(raw)
        when = datetime.fromisoformat(e["event_time"])
        if when.tzinfo is None:
            raise ValueError("event_time has no timezone")
        out = {"event_id": str(e["event_id"]), "device_id": str(e["device_id"]),
               "branch": str(e["branch"]), "event_time": when.timestamp(),
               "temp_c": float(e["temp_c"]), "sent_at": float(e["sent_at"])}
    except (KeyError, TypeError, ValueError, AttributeError) as err:
        raise ValueError(f"bad event: {err!r}") from err
    if not math.isfinite(out["temp_c"]) or not -60 <= out["temp_c"] <= 80:
        raise ValueError("temperature outside sensor range")
    if out["event_time"] > now + config.MAX_FUTURE_S:
        raise ValueError("event_time is in the future: check the device clock")
    return out


def apply_event(db, e, now):
    """Apply one event. Returns 'accepted', 'late' or 'duplicate'."""
    if db.execute("SELECT 1 FROM readings WHERE event_id=?", (e["event_id"],)).fetchone():
        return "duplicate"

    dev, t = e["device_id"], e["event_time"]
    row = db.execute("SELECT max_event_time FROM devices WHERE device_id=?", (dev,)).fetchone()
    # The watermark is kept per device, so one offline cold room neither blocks the
    # others nor has its backlog thrown away because the others moved on.
    old_max = row["max_event_time"] if row else -math.inf
    watermark = old_max - config.ALLOWED_LATENESS_S
    start = math.floor(t / config.WINDOW_S) * config.WINDOW_S
    end = start + config.WINDOW_S
    late = end <= watermark                        # its window has already closed

    db.execute("INSERT INTO readings VALUES(?,?,?,?,?,?,?,?,NULL)",
               (e["event_id"], dev, e["branch"], t, e["temp_c"], int(late), e["sent_at"], now))
    if late:
        return "late"                              # kept for audit, closed result unchanged

    new_max = max(old_max, t)
    db.execute("""INSERT INTO devices VALUES(?,?,?) ON CONFLICT(device_id)
                  DO UPDATE SET max_event_time=excluded.max_event_time, branch=excluded.branch""",
               (dev, e["branch"], new_max))
    agg = db.execute("""SELECT AVG(temp_c) a, MAX(temp_c) m, COUNT(*) n FROM readings
                        WHERE device_id=? AND event_time>=? AND event_time<? AND is_late=0""",
                     (dev, start, end)).fetchone()
    db.execute("""INSERT INTO windows VALUES(?,?,?,?,?,?,'OPEN',?)
                  ON CONFLICT(device_id, window_start) DO UPDATE SET avg_temp=excluded.avg_temp,
                  max_temp=excluded.max_temp, n=excluded.n, updated_at=excluded.updated_at""",
               (dev, start, end, agg["a"], agg["m"], agg["n"], now))
    db.execute("UPDATE windows SET status='CLOSED' WHERE device_id=? AND status='OPEN' AND window_end<=?",
               (dev, new_max - config.ALLOWED_LATENESS_S))
    _check_breach(db, dev, e["branch"], now)
    return "accepted"


def _check_breach(db, dev, branch, now):
    """Alert when every reading for SUSTAINED_S is above the limit. One alert per episode."""
    newest = db.execute("""SELECT event_time, temp_c FROM readings WHERE device_id=? AND is_late=0
                           ORDER BY event_time DESC LIMIT 1""", (dev,)).fetchone()
    if newest["temp_c"] <= config.TEMP_LIMIT_C:
        db.execute("UPDATE alerts SET resolved_at=? WHERE device_id=? AND resolved_at IS NULL",
                   (newest["event_time"], dev))
        return
    last_ok = db.execute("""SELECT event_time t FROM readings WHERE device_id=? AND is_late=0
                            AND temp_c<=? ORDER BY event_time DESC LIMIT 1""",
                         (dev, config.TEMP_LIMIT_C)).fetchone()
    began = db.execute("""SELECT MIN(event_time) t FROM readings WHERE device_id=? AND is_late=0
                          AND event_time>?""", (dev, last_ok["t"] if last_ok else -1)).fetchone()["t"]
    if newest["event_time"] - began >= config.SUSTAINED_S:
        db.execute("""INSERT OR IGNORE INTO alerts(device_id,branch,breach_start,
                      detected_event_time,temp_c,created_at) VALUES(?,?,?,?,?,?)""",
                   (dev, branch, began, newest["event_time"], newest["temp_c"], now))


def process_batch(db, messages, clock=time.time):
    """messages: iterable of (source, raw_bytes). One atomic transaction."""
    counts = {"accepted": 0, "late": 0, "duplicate": 0, "rejected": 0}
    with transaction(db):
        for src, raw in messages:
            now = clock()
            try:
                event = parse(raw, now)
            except ValueError as err:
                db.execute("INSERT OR IGNORE INTO dead_letters VALUES(?,?,?,?)",
                           (src, (raw or b"").decode("utf-8", "replace"), str(err), now))
                counts["rejected"] += 1
                continue
            counts[apply_event(db, event, now)] += 1
    return counts

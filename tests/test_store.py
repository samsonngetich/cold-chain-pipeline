import json
import sys
from datetime import datetime
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parents[1]))
import config
import notify
import store

T0 = 1_800_000_000 // 300 * 300      # start of a 5-minute window


@pytest.fixture
def db(tmp_path):
    return store.connect(str(tmp_path / "t.db"))


def ev(i, t, temp=4.0, dev="CR-M118"):
    return (f"t-0-{i}", json.dumps({"event_id": f"e{i}", "device_id": dev, "branch": "Nakuru",
            "event_time": datetime.fromtimestamp(T0 + t, store.EAT).isoformat(),
            "temp_c": temp, "sent_at": T0 + t}).encode())


def run(db, *events):
    return store.process_batch(db, events, clock=lambda: T0 + 5000)


def test_out_of_order_event_lands_in_its_event_time_window(db):
    run(db, ev(1, 290, 4), ev(2, 310, 6), ev(3, 295, 8))
    w = db.execute("SELECT * FROM windows ORDER BY window_start").fetchall()
    assert [(x["n"], x["avg_temp"]) for x in w] == [(2, 6.0), (1, 6.0)]


def test_window_closes_only_when_watermark_passes(db):
    run(db, ev(1, 10), ev(2, 359))
    assert db.execute("SELECT status FROM windows WHERE window_start=?", (T0,)).fetchone()[0] == "OPEN"
    run(db, ev(3, 360))
    assert db.execute("SELECT status FROM windows WHERE window_start=?", (T0,)).fetchone()[0] == "CLOSED"


def test_too_late_event_is_kept_but_does_not_change_closed_window(db):
    c = run(db, ev(1, 10, 4), ev(2, 400, 4), ev(3, 20, 30))
    assert c["late"] == 1
    assert db.execute("SELECT avg_temp FROM windows WHERE window_start=?", (T0,)).fetchone()[0] == 4


def test_redelivered_batch_changes_nothing(db):
    batch = [ev(i, i * 2, 4 + i % 3) for i in range(50)]
    run(db, *batch)
    before = [tuple(r) for r in db.execute("SELECT * FROM windows")]
    assert run(db, *batch)["duplicate"] == 50
    assert [tuple(r) for r in db.execute("SELECT * FROM windows")] == before


def test_offline_device_backlog_is_not_late_because_others_moved_on(db):
    run(db, ev(1, 10), ev(2, 2000, dev="OTHER"))
    assert run(db, ev(3, 20), ev(4, 30)) == {"accepted": 2, "late": 0, "duplicate": 0, "rejected": 0}


def test_sustained_breach_alerts_once_then_resolves_and_can_alert_again(db):
    n = lambda: db.execute("SELECT COUNT(*) FROM alerts").fetchone()[0]
    run(db, *[ev(i, i * 10, 9) for i in range(30)])          # 290 s
    assert n() == 0
    run(db, *[ev(i, i * 10, 9) for i in range(30, 50)])
    assert n() == 1
    run(db, ev(50, 500, 4))
    assert db.execute("SELECT resolved_at FROM alerts").fetchone()[0] == T0 + 500
    run(db, *[ev(i, i * 10, 9) for i in range(51, 90)])
    assert n() == 2


def test_one_cool_reading_restarts_the_five_minutes(db):
    run(db, *[ev(i, i * 10, 8.0 if i == 20 else 9) for i in range(45)])
    assert db.execute("SELECT COUNT(*) FROM alerts").fetchone()[0] == 0


def test_bad_events_do_not_stop_the_pipeline(db):
    c = run(db, ("a", b"not json"), ("b", b"[]"), ("c", None), ev(1, 99999), ev(2, 10, float("nan")), ev(3, 10))
    assert c["rejected"] == 5 and c["accepted"] == 1


def test_crash_mid_batch_rolls_back(db, monkeypatch):
    real = store.apply_event
    def boom(d, e, now):
        if e["event_id"] == "e2":
            raise RuntimeError("killed")
        return real(d, e, now)
    monkeypatch.setattr(store, "apply_event", boom)
    with pytest.raises(RuntimeError):
        run(db, ev(1, 10), ev(2, 20))
    assert db.execute("SELECT COUNT(*) FROM readings").fetchone()[0] == 0


def test_failed_sms_is_retried(db, monkeypatch):
    run(db, *[ev(i, i * 10, 9) for i in range(40)])
    monkeypatch.setattr(config, "AT_API_KEY", "k")
    monkeypatch.setattr(config, "ALERT_PHONE", "+254700000000")
    calls = []
    def flaky(text):
        calls.append(text)
        if len(calls) == 1:
            raise RuntimeError("down")
    monkeypatch.setattr(notify, "send_sms", flaky)
    notify.send_pending(db, now=1000)
    assert db.execute("SELECT send_status FROM alerts").fetchone()[0] == "PENDING"
    notify.send_pending(db, now=1005)      # too soon
    notify.send_pending(db, now=1020)
    assert len(calls) == 2
    assert db.execute("SELECT send_status,channel FROM alerts").fetchone()[:] == ("SENT", "SMS")

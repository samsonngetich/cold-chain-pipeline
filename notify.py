"""Send pending alerts by Africa's Talking SMS, or to console and alerts.log.

Alerts are saved as PENDING in the same transaction as the readings, then sent
here. If the SMS service is down, the alert stays PENDING and is retried.
"""
import time
from pathlib import Path

import requests

import config
from store import eat

RETRY_AFTER_S = 15
MAX_ATTEMPTS = 20


def message(a):
    minutes = (a["detected_event_time"] - a["breach_start"]) / 60
    return (f"COLD ROOM ALERT {a['branch']} {a['device_id']}: {a['temp_c']:.1f}C, above "
            f"{config.TEMP_LIMIT_C:.0f}C for {minutes:.0f} min since {eat(a['breach_start'])[11:16]}. "
            "Check door and compressor now.")


def send_sms(text):
    host = "api.sandbox.africastalking.com" if config.AT_USERNAME == "sandbox" else "api.africastalking.com"
    r = requests.post(f"https://{host}/version1/messaging",
                      headers={"apiKey": config.AT_API_KEY, "Accept": "application/json"},
                      data={"username": config.AT_USERNAME, "to": config.ALERT_PHONE, "message": text},
                      timeout=8)
    r.raise_for_status()
    recipients = r.json()["SMSMessageData"]["Recipients"]
    if not recipients or recipients[0].get("statusCode") not in (100, 101, 102):
        raise RuntimeError(f"SMS not accepted: {r.text[:200]}")


def send_pending(db, now=None):
    now = now or time.time()
    rows = db.execute("""SELECT * FROM alerts WHERE send_status='PENDING' AND attempts<?
                         AND last_attempt<=?""", (MAX_ATTEMPTS, now - RETRY_AFTER_S)).fetchall()
    for a in rows:
        text = message(a)
        try:
            if config.AT_API_KEY and config.ALERT_PHONE:
                send_sms(text)
                channel = "SMS"
            else:
                with Path(__file__).with_name("alerts.log").open("a", encoding="utf-8") as f:
                    f.write(f"{eat(now)} {text}\n")
                channel = "CONSOLE"
            print(f"\n*** {channel} ALERT SENT: {text}\n", flush=True)
            db.execute("UPDATE alerts SET send_status='SENT',channel=?,sent_at=?,attempts=attempts+1 WHERE id=?",
                       (channel, time.time(), a["id"]))
        except (requests.RequestException, RuntimeError, KeyError, ValueError, OSError) as err:
            print(f"Alert {a['id']} not sent, will retry: {err}", flush=True)
            db.execute("UPDATE alerts SET attempts=attempts+1,last_attempt=? WHERE id=?", (now, a["id"]))

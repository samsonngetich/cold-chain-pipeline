"""Live dashboard. Run with: streamlit run dashboard.py"""
import time

import altair as alt
import pandas as pd
import streamlit as st

import config
import store

REFRESH_S = 2
SILENT_AFTER_S = 30

st.set_page_config(page_title="Cold chain monitor", layout="wide")
if "db" not in st.session_state:
    st.session_state.db = store.connect()
    # Events stored before this page opened must not count as dashboard latency.
    st.session_state.db.execute("UPDATE readings SET displayed_at=0 WHERE displayed_at IS NULL")


def local(series):
    return pd.to_datetime(series, unit="s", utc=True).dt.tz_convert("Africa/Nairobi").dt.tz_localize(None)


@st.fragment(run_every=REFRESH_S)
def live():
    db = st.session_state.db
    now = time.time()
    st.title("Savanna Fresh cold chain")
    devices = db.execute("SELECT * FROM devices ORDER BY device_id").fetchall()
    if not devices:
        st.info("Waiting for the first reading. Start the consumer and the producer.")
        return
    # Remember exactly which rows this refresh includes.
    last_row = db.execute("SELECT MAX(rowid) r FROM readings").fetchone()["r"]
    as_of = max(d["max_event_time"] for d in devices)
    st.markdown(f"**Data as of {store.eat(as_of)} EAT** ({max(0, now - as_of):.0f} s ago)")
    if now - as_of > SILENT_AFTER_S:
        st.warning("No new data from any device. Check the consumer, the broker and the network.")

    open_alerts = {r["device_id"] for r in db.execute("SELECT device_id FROM alerts WHERE resolved_at IS NULL")}
    for col, d in zip(st.columns(len(devices)), devices):
        r = db.execute("""SELECT temp_c FROM readings WHERE device_id=? AND is_late=0
                          ORDER BY event_time DESC LIMIT 1""", (d["device_id"],)).fetchone()
        silent = now - d["max_event_time"]
        with col.container(border=True):
            st.metric(f"{d['branch']} · {d['device_id']}", f"{r['temp_c']:.1f} °C")
            if d["device_id"] in open_alerts:
                st.error("BREACH: alert raised" + (", now SILENT" if silent > SILENT_AFTER_S else ""))
            elif silent > SILENT_AFTER_S:
                st.warning(f"SILENT for {silent:.0f} s")
            elif r["temp_c"] > config.TEMP_LIMIT_C:
                st.warning("Above limit, not yet sustained")
            else:
                st.success("Normal")

    df = pd.read_sql("""SELECT device_id, event_time, temp_c FROM readings
                        WHERE is_late=0 AND event_time>? ORDER BY event_time""", db, params=(as_of - 1200,))
    df["time"] = local(df["event_time"])
    line = alt.Chart(df).mark_line().encode(
        x=alt.X("time:T", title="Event time (EAT)", axis=alt.Axis(format="%H:%M:%S")),
        y=alt.Y("temp_c:Q", title="Temperature (°C)"),
        color=alt.Color("device_id:N", title="Cold room",
                        scale=alt.Scale(range=["#1565c0", "#ef6c00", "#00897b", "#6a1b9a"])))
    limit = alt.Chart(pd.DataFrame({"y": [config.TEMP_LIMIT_C]})).mark_rule(
        color="#c62828", strokeDash=[6, 4]).encode(y="y:Q")
    st.altair_chart((line + limit).properties(height=300), width="stretch")

    left, right = st.columns(2)
    with left:
        st.subheader(f"{config.WINDOW_S // 60}-minute windows")
        w = pd.read_sql("SELECT * FROM windows ORDER BY window_start DESC, device_id LIMIT 12", db)
        w["Window"] = local(w.window_start).dt.strftime("%H:%M") + "–" + local(w.window_end).dt.strftime("%H:%M")
        st.dataframe(w.rename(columns={"device_id": "Cold room", "avg_temp": "Avg °C", "max_temp": "Max °C",
                     "n": "Readings", "status": "Status"})[["Window", "Cold room", "Avg °C", "Max °C", "Readings", "Status"]]
                     .round(2), hide_index=True, width="stretch")
    with right:
        st.subheader("Alerts")
        al = db.execute("SELECT * FROM alerts ORDER BY id DESC LIMIT 10").fetchall()
        if al:
            st.dataframe(pd.DataFrame([{
                "Cold room": a["device_id"], "Breach began": store.eat(a["breach_start"])[11:],
                "Alerted": store.eat(a["created_at"])[11:], "Sent by": a["channel"] or a["send_status"],
                "State": "Resolved" if a["resolved_at"] else "OPEN"} for a in al]),
                hide_index=True, width="stretch")
        else:
            st.caption("No alerts.")
        late = db.execute("SELECT COUNT(*) c FROM readings WHERE is_late=1").fetchone()["c"]
        bad = db.execute("SELECT COUNT(*) c FROM dead_letters").fetchone()["c"]
        st.caption(f"Too late for their window: {late} · Rejected as invalid: {bad}")

    db.execute("UPDATE readings SET displayed_at=? WHERE displayed_at IS NULL AND rowid<=?",
               (time.time(), last_row))


live()

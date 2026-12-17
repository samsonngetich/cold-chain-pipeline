"""Regenerate docs/architecture.png (needs matplotlib)."""
from pathlib import Path
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch

fig, ax = plt.subplots(figsize=(14, 6.2), dpi=150)
ax.set(xlim=(0, 14), ylim=(0, 6.2)); ax.axis("off")


def box(x, y, w, h, title, body, fill):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.1", fc=fill, ec="#37474f", lw=1.3))
    ax.text(x + w / 2, y + h - 0.3, title, ha="center", va="center", fontsize=12, weight="bold")
    ax.text(x + w / 2, y + (h - 0.45) / 2, body, ha="center", va="center", fontsize=10, linespacing=1.45)


def arrow(a, b, label, lx, ly, style="-"):
    ax.annotate("", b, a, arrowprops=dict(arrowstyle="-|>", lw=1.6, color="#37474f", ls=style))
    ax.text(lx, ly, label, ha="center", va="center", fontsize=9.5, color="#263238")


ax.text(0.2, 5.9, "Cold-chain streaming pipeline", fontsize=16, weight="bold", va="center")
box(0.2, 3.1, 2.4, 2.0, "Producer", "3 simulated cold rooms\nout-of-order, late and\nduplicate events", "#e3f2fd")
box(3.9, 3.1, 2.4, 2.0, "Redpanda", "topic: cold_chain\n3 partitions\nkey = device_id", "#fff3e0")
box(7.6, 3.1, 2.6, 2.0, "Consumer", "5-min tumbling window\n60 s watermark per device\nbreach rule > 8 °C, 5 min", "#e8f5e9")
box(11.5, 3.1, 2.3, 2.0, "SQLite", "readings, windows\nalerts, dead letters", "#f3e5f5")
box(11.5, 0.4, 2.3, 1.6, "Streamlit", "live dashboard\n'data as of' stamp", "#e3f2fd")
box(7.6, 0.4, 2.6, 1.6, "Alert", "Africa's Talking SMS\nor console + alerts.log", "#ffebee")
arrow((2.65, 4.1), (3.85, 4.1), "JSON\nevents", 3.25, 4.5)
arrow((6.35, 4.35), (7.55, 4.35), "poll", 6.95, 4.55)
arrow((10.25, 4.35), (11.45, 4.35), "1. one write\ntransaction", 10.85, 4.75)
arrow((7.55, 3.6), (6.35, 3.6), "2. commit\noffset", 6.95, 3.2)
arrow((12.65, 3.05), (12.65, 2.05), "refresh\nevery 2 s", 13.2, 2.55)
arrow((8.9, 3.05), (8.9, 2.05), "3. send pending\nalerts, retry", 9.65, 2.55)
fig.savefig(Path(__file__).with_name("architecture.png"), bbox_inches="tight", facecolor="white")

"""Settings. Every value can be overridden by an environment variable or .env."""
import os
from pathlib import Path

_env = Path(__file__).with_name(".env")
if _env.exists():
    for _line in _env.read_text(encoding="utf-8").splitlines():
        _line = _line.strip()
        if _line and not _line.startswith("#") and "=" in _line:
            _k, _v = _line.split("=", 1)
            os.environ.setdefault(_k.strip(), _v.strip())

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "127.0.0.1:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "cold_chain")
GROUP = os.getenv("KAFKA_GROUP", "cold-chain-aggregator")
DB_PATH = os.getenv("DB_PATH", str(Path(__file__).with_name("coldchain.db")))

WINDOW_S = int(os.getenv("WINDOW_S", "300"))              # 5-minute tumbling window
ALLOWED_LATENESS_S = int(os.getenv("ALLOWED_LATENESS_S", "60"))
MAX_FUTURE_S = 60                                         # reject broken device clocks
TEMP_LIMIT_C = float(os.getenv("TEMP_LIMIT_C", "8.0"))
SUSTAINED_S = int(os.getenv("SUSTAINED_S", "300"))        # breach must last 5 minutes

AT_USERNAME = os.getenv("AT_USERNAME", "sandbox")
AT_API_KEY = os.getenv("AT_API_KEY", "")
ALERT_PHONE = os.getenv("ALERT_PHONE", "")

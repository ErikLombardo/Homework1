import os
import re

DATABASE_URL = os.environ["DATABASE_URL"]
USERS_SERVICE_URL = os.environ["USERS_SERVICE_URL"]
TWELVE_DATA_API_KEY = os.environ["TWELVE_DATA_API_KEY"].strip()
TWELVE_DATA_BASE_URL = os.getenv("TWELVE_DATA_BASE_URL", "https://api.twelvedata.com")
DEFAULT_HISTORY_DAYS = int(os.getenv("DEFAULT_HISTORY_DAYS", "15"))
HTTP_TIMEOUT_SECONDS = float(os.getenv("HTTP_TIMEOUT_SECONDS", "5.0"))

SYMBOL_REGEX = re.compile(r"^[A-Z0-9.\-]{1,15}$")
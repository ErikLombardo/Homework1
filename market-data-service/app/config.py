from contextvars import ContextVar
import logging
import os
import re

DATABASE_URL = os.environ["DATABASE_URL"]
USERS_SERVICE_URL = os.environ["USERS_SERVICE_URL"]
TWELVE_DATA_API_KEY = os.environ["TWELVE_DATA_API_KEY"].strip()
TWELVE_DATA_BASE_URL = os.getenv("TWELVE_DATA_BASE_URL", "https://api.twelvedata.com")
DEFAULT_HISTORY_DAYS = int(os.getenv("DEFAULT_HISTORY_DAYS", "15"))
HTTP_TIMEOUT_SECONDS = float(os.getenv("HTTP_TIMEOUT_SECONDS", "5.0"))

SYMBOL_REGEX = re.compile(r"^[A-Z0-9.\-]{1,15}$")

request_id_ctx: ContextVar[str] = ContextVar("req_id", default="-")


class RequestIdFilter(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        record.req_id = request_id_ctx.get()
        return True


handler = logging.StreamHandler()
handler.addFilter(RequestIdFilter())
handler.setFormatter(
    logging.Formatter(
        "%(asctime)s [%(levelname)s] [market-data-service] [req_id=%(req_id)s] %(message)s"
    )
)
logger = logging.getLogger("market-data-service")
logger.setLevel(logging.INFO)
logger.handlers = [handler]
logger.propagate = False
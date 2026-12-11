from contextvars import ContextVar
from decimal import Decimal
import logging
import os
import re

DATABASE_URL = os.environ["DATABASE_URL"]
USERS_SERVICE_URL = os.environ["USERS_SERVICE_URL"]
INITIAL_CASH = Decimal(os.getenv("INITIAL_CASH", "10000.000000"))
GRPC_PORT = int(os.getenv("GRPC_PORT", "50051"))
HTTP_TIMEOUT_SECONDS = float(os.getenv("HTTP_TIMEOUT_SECONDS", "3.0"))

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
        "%(asctime)s [%(levelname)s] [portfolio-service] [req_id=%(req_id)s] %(message)s"
    )
)
logger = logging.getLogger("portfolio-service")
logger.setLevel(logging.INFO)
logger.handlers = [handler]
logger.propagate = False
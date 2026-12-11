from contextvars import ContextVar
import logging
import os
import re

import grpc

DATABASE_URL = os.environ["DATABASE_URL"]
USERS_SERVICE_URL = os.environ["USERS_SERVICE_URL"]
MARKET_DATA_SERVICE_URL = os.environ["MARKET_DATA_SERVICE_URL"]
PORTFOLIO_GRPC_TARGET = os.environ["PORTFOLIO_GRPC_TARGET"]
HTTP_TIMEOUT_SECONDS = float(os.getenv("HTTP_TIMEOUT_SECONDS", "3.0"))
GRPC_TIMEOUT_SECONDS = float(os.getenv("GRPC_TIMEOUT_SECONDS", "3.0"))
GRPC_MAX_RETRIES = int(os.getenv("GRPC_MAX_RETRIES", "2"))

SYMBOL_REGEX = re.compile(r"^[A-Z0-9.\-]{1,15}$")

TRANSIENT_GRPC_CODES = {
    grpc.StatusCode.UNAVAILABLE,
    grpc.StatusCode.DEADLINE_EXCEEDED,
}

request_id_ctx: ContextVar[str] = ContextVar("req_id", default="-")


class RequestIdFilter(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        record.req_id = request_id_ctx.get()
        return True


handler = logging.StreamHandler()
handler.addFilter(RequestIdFilter())
handler.setFormatter(
    logging.Formatter(
        "%(asctime)s [%(levelname)s] [orders-service] [req_id=%(req_id)s] %(message)s"
    )
)
logger = logging.getLogger("orders-service")
logger.setLevel(logging.INFO)
logger.handlers = [handler]
logger.propagate = False


def get_outgoing_headers() -> dict[str, str]:
    req_id = request_id_ctx.get()
    return {"X-Request-ID": req_id} if req_id != "-" else {}
from contextvars import ContextVar
import logging
import os

DATABASE_URL = os.environ["DATABASE_URL"]
PORTFOLIO_SERVICE_URL = os.environ["PORTFOLIO_SERVICE_URL"]
HTTP_TIMEOUT_SECONDS = float(os.getenv("HTTP_TIMEOUT_SECONDS", "3.0"))

request_id_ctx: ContextVar[str] = ContextVar("request_id", default="-")


class RequestIdFilter(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        record.request_id = request_id_ctx.get()
        return True


handler = logging.StreamHandler()
handler.addFilter(RequestIdFilter())
handler.setFormatter(
    logging.Formatter(
        "%(asctime)s [%(levelname)s] [users-service] [req_id=%(request_id)s] %(message)s"
    )
)
logger = logging.getLogger("users-service")
logger.setLevel(logging.INFO)
logger.handlers = [handler]
logger.propagate = False
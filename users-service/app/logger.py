from contextvars import ContextVar
import logging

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
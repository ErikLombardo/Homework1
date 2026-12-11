from contextvars import ContextVar
import logging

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
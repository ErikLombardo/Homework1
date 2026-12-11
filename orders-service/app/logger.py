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
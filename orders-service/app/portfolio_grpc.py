import time

from fastapi import HTTPException
import grpc

import portfolio_pb2
import portfolio_pb2_grpc
from app.config import (
    GRPC_MAX_RETRIES,
    GRPC_TIMEOUT_SECONDS,
    PORTFOLIO_GRPC_TARGET,
    TRANSIENT_GRPC_CODES,
)
from app.logger import logger, request_id_ctx
from app.models import OrderDB

grpc_channel: grpc.Channel | None = None
portfolio_stub: portfolio_pb2_grpc.PortfolioServiceStub | None = None


def init_portfolio_grpc() -> None:
    global grpc_channel, portfolio_stub
    grpc_channel = grpc.insecure_channel(PORTFOLIO_GRPC_TARGET)
    portfolio_stub = portfolio_pb2_grpc.PortfolioServiceStub(grpc_channel)


def close_portfolio_grpc() -> None:
    global grpc_channel, portfolio_stub
    if grpc_channel is not None:
        grpc_channel.close()
        grpc_channel = None
        portfolio_stub = None


def apply_order_via_grpc(order: OrderDB) -> portfolio_pb2.ApplyOrderResponse:
    assert portfolio_stub is not None
    req_id = request_id_ctx.get()
    metadata = (("x-request-id", req_id),) if req_id != "-" else ()

    side_enum = portfolio_pb2.BUY if order.side == "BUY" else portfolio_pb2.SELL
    grpc_request = portfolio_pb2.ApplyOrderRequest(
        order_id=order.order_id,
        user_id=order.user_id,
        symbol=order.symbol,
        side=side_enum,
        quantity=order.quantity,
        price=str(order.price),
    )

    last_error: grpc.RpcError | None = None
    for attempt in range(1, GRPC_MAX_RETRIES + 2):
        try:
            return portfolio_stub.ApplyOrder(
                grpc_request,
                timeout=GRPC_TIMEOUT_SECONDS,
                metadata=metadata,
            )
        except grpc.RpcError as exc:
            last_error = exc
            code = exc.code()
            if code in TRANSIENT_GRPC_CODES and attempt <= GRPC_MAX_RETRIES:
                backoff = 0.2 * attempt
                logger.warning(
                    "gRPC ApplyOrder fallita (%s) per order_id=%s, retry %d/%d tra %.1fs",
                    code.name,
                    order.order_id,
                    attempt,
                    GRPC_MAX_RETRIES,
                    backoff,
                )
                time.sleep(backoff)
                continue
            break

    assert last_error is not None
    code = last_error.code()
    logger.error(
        "Errore gRPC definitivo su ApplyOrder per order_id=%s: %s (%s)",
        order.order_id,
        code.name,
        last_error.details(),
    )
    if code == grpc.StatusCode.DEADLINE_EXCEEDED:
        raise HTTPException(
            status_code=504,
            detail=f"Timeout da portfolio-service; ordine {order.order_id} salvato in stato PENDING.",
        )
    if code == grpc.StatusCode.UNAVAILABLE:
        raise HTTPException(
            status_code=503,
            detail=f"portfolio-service non raggiungibile; ordine {order.order_id} salvato in stato PENDING.",
        )
    if code == grpc.StatusCode.INVALID_ARGUMENT:
        raise HTTPException(status_code=400, detail=f"Richiesta rifiutata da portfolio: {last_error.details()}")
    raise HTTPException(status_code=502, detail="Errore interno di portfolio-service.")
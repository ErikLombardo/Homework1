from concurrent import futures
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
import uuid

import grpc
from sqlalchemy.exc import IntegrityError

import portfolio_pb2
import portfolio_pb2_grpc
from app.config import GRPC_PORT, INITIAL_CASH, SYMBOL_REGEX
from app.logger import logger, request_id_ctx
from app.db import SessionLocal
from app.models import AppliedOrderDB, PortfolioDB, PositionDB

STATUS_TO_PROTO = {
    "APPLIED": portfolio_pb2.APPLIED,
    "INSUFFICIENT_FUNDS": portfolio_pb2.INSUFFICIENT_FUNDS,
    "INSUFFICIENT_SHARES": portfolio_pb2.INSUFFICIENT_SHARES,
    "PORTFOLIO_NOT_FOUND": portfolio_pb2.PORTFOLIO_NOT_FOUND,
}

grpc_server: grpc.Server | None = None


def _response_from_record(record: AppliedOrderDB) -> portfolio_pb2.ApplyOrderResponse:
    return portfolio_pb2.ApplyOrderResponse(
        status=STATUS_TO_PROTO.get(record.status, portfolio_pb2.APPLY_STATUS_UNSPECIFIED),
        message=record.message,
    )


class PortfolioGrpcServicer(portfolio_pb2_grpc.PortfolioServiceServicer):
    def ApplyOrder(self, request, context):
        # Propaga X-Request-ID dai metadata gRPC (minuscoli in HTTP/2)
        metadata = dict(context.invocation_metadata())
        req_id = metadata.get("x-request-id") or str(uuid.uuid4())
        token = request_id_ctx.set(req_id)
        context.set_trailing_metadata((("x-request-id", req_id),))

        db = SessionLocal()
        try:
            # 1. Validazione formale dei campi della richiesta
            order_id = request.order_id.strip()
            if not order_id or len(order_id) > 64:
                context.abort(grpc.StatusCode.INVALID_ARGUMENT, "order_id non valido.")

            if request.user_id <= 0:
                context.abort(grpc.StatusCode.INVALID_ARGUMENT, "user_id non valido.")

            symbol = request.symbol.strip().upper()
            if not SYMBOL_REGEX.match(symbol):
                context.abort(grpc.StatusCode.INVALID_ARGUMENT, "symbol non valido.")

            if request.side == portfolio_pb2.BUY:
                side_str = "BUY"
            elif request.side == portfolio_pb2.SELL:
                side_str = "SELL"
            else:
                context.abort(grpc.StatusCode.INVALID_ARGUMENT, "side deve essere BUY o SELL.")

            if request.quantity <= 0:
                context.abort(grpc.StatusCode.INVALID_ARGUMENT, "quantity deve essere un intero positivo.")

            try:
                price = Decimal(request.price.strip())
            except InvalidOperation:
                context.abort(grpc.StatusCode.INVALID_ARGUMENT, "price non è un decimale valido.")

            if price <= 0:
                context.abort(grpc.StatusCode.INVALID_ARGUMENT, "price deve essere positivo.")

            logger.info(
                "gRPC ApplyOrder: order_id=%s user_id=%s %s %s x %s @ %s",
                order_id,
                request.user_id,
                side_str,
                request.quantity,
                symbol,
                price,
            )

            # 2. Fast-path idempotenza: se già processato, ritorna lo stesso esito senza modificare nulla
            existing = db.get(AppliedOrderDB, order_id)
            if existing is not None:
                logger.info("Idempotency HIT per order_id=%s (status=%s)", order_id, existing.status)
                return _response_from_record(existing)

            # 3. Lock pessimistico sulla riga del portafoglio (serializza ordini e chiusure concorrenti)
            portfolio = (
                db.query(PortfolioDB)
                .filter(PortfolioDB.user_id == request.user_id)
                .with_for_update()
                .first()
            )

            # Ricontrollo idempotenza dopo acquisizione lock (copre retry simultanei nello stesso ms)
            existing = db.get(AppliedOrderDB, order_id)
            if existing is not None:
                db.rollback()
                logger.info("Idempotency HIT post-lock per order_id=%s", order_id)
                return _response_from_record(existing)

            if portfolio is None or portfolio.status != "ACTIVE":
                msg = (
                    f"Portafoglio non trovato per user_id={request.user_id}."
                    if portfolio is None
                    else f"Portafoglio chiuso per user_id={request.user_id}."
                )
                record = AppliedOrderDB(
                    order_id=order_id,
                    user_id=request.user_id,
                    symbol=symbol,
                    side=side_str,
                    quantity=request.quantity,
                    price=price,
                    status="PORTFOLIO_NOT_FOUND",
                    message=msg,
                )
                db.add(record)
                db.commit()
                logger.warning("Ordine %s rifiutato: %s", order_id, msg)
                return _response_from_record(record)

            position = db.get(PositionDB, (request.user_id, symbol))
            current_qty = position.quantity if position is not None else 0
            total_amount = (price * Decimal(request.quantity)).quantize(
                Decimal("0.000001"), rounding=ROUND_HALF_UP
            )

            status_str = "APPLIED"
            message = "OK"

            if side_str == "BUY":
                if portfolio.cash < total_amount:
                    status_str = "INSUFFICIENT_FUNDS"
                    message = (
                        f"Saldo insufficiente: richiesti {total_amount} USD, "
                        f"disponibili {portfolio.cash} USD."
                    )
                else:
                    portfolio.cash = portfolio.cash - total_amount
                    new_qty = current_qty + request.quantity
                    if position is None:
                        db.add(PositionDB(user_id=request.user_id, symbol=symbol, quantity=new_qty))
                    else:
                        position.quantity = new_qty
            else:  # SELL
                if current_qty < request.quantity:
                    status_str = "INSUFFICIENT_SHARES"
                    message = (
                        f"Azioni insufficienti per {symbol}: richieste {request.quantity}, "
                        f"possedute {current_qty}."
                    )
                else:
                    portfolio.cash = portfolio.cash + total_amount
                    new_qty = current_qty - request.quantity
                    if new_qty == 0:
                        db.delete(position)
                    else:
                        position.quantity = new_qty

            record = AppliedOrderDB(
                order_id=order_id,
                user_id=request.user_id,
                symbol=symbol,
                side=side_str,
                quantity=request.quantity,
                price=price,
                status=status_str,
                message=message,
            )
            db.add(record)
            db.commit()

            logger.info(
                "Ordine %s elaborato: status=%s cash_after=%s",
                order_id,
                status_str,
                portfolio.cash,
            )
            return _response_from_record(record)

        except IntegrityError:
            db.rollback()
            existing = db.get(AppliedOrderDB, request.order_id.strip())
            if existing is not None:
                return _response_from_record(existing)
            logger.exception("IntegrityError inatteso in ApplyOrder per order_id=%s", request.order_id)
            context.abort(grpc.StatusCode.INTERNAL, "Errore di integrità durante l'aggiornamento del portafoglio.")
        finally:
            db.close()
            request_id_ctx.reset(token)


def start_grpc_server() -> None:
    global grpc_server
    grpc_server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    portfolio_pb2_grpc.add_PortfolioServiceServicer_to_server(
        PortfolioGrpcServicer(), grpc_server
    )
    grpc_server.add_insecure_port(f"[::]:{GRPC_PORT}")
    grpc_server.start()
    logger.info(
        "portfolio-service avviato (REST :8000, gRPC :%d, INITIAL_CASH=%s USD)",
        GRPC_PORT,
        INITIAL_CASH,
    )


def stop_grpc_server() -> None:
    global grpc_server
    if grpc_server is not None:
        grpc_server.stop(grace=5)
        grpc_server = None
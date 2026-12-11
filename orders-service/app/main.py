from contextlib import asynccontextmanager
from datetime import datetime, timezone
from decimal import Decimal, ROUND_HALF_UP
import uuid

from fastapi import Depends, FastAPI, Header, HTTPException, Request
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

import portfolio_pb2
from app.config import PORTFOLIO_GRPC_TARGET
from app.logger import logger, request_id_ctx
from app.db import Base, engine, get_db
from app.market_data import (
    close_market_data_client,
    fetch_latest_price,
    init_market_data_client,
)
from app.models import OrderDB
from app.portfolio_grpc import (
    apply_order_via_grpc,
    close_portfolio_grpc,
    init_portfolio_grpc,
)
from app.schemas import OrderCreate, OrderOut
from app.users import close_users_client, init_users_client, verify_user_exists


def _assert_same_order_payload(existing: OrderDB, body: OrderCreate) -> None:
    if (
        existing.user_id != body.user_id
        or existing.symbol != body.symbol
        or existing.side != body.side
        or existing.quantity != body.quantity
    ):
        raise HTTPException(
            status_code=409,
            detail=(
                f"Idempotency-Key '{existing.order_id}' già utilizzata "
                "per un ordine con parametri differenti."
            ),
        )


@asynccontextmanager
async def lifespan(app: FastAPI):
    Base.metadata.create_all(bind=engine)
    init_users_client()
    init_market_data_client()
    init_portfolio_grpc()

    logger.info("orders-service avviato (REST :8000, gRPC target=%s)", PORTFOLIO_GRPC_TARGET)
    yield
    close_portfolio_grpc()
    close_market_data_client()
    close_users_client()
    engine.dispose()


app = FastAPI(title="Orders Service", version="1.0.0", lifespan=lifespan)


@app.middleware("http")
async def request_id_middleware(request: Request, call_next):
    req_id = request.headers.get("X-Request-ID") or str(uuid.uuid4())
    token = request_id_ctx.set(req_id)
    logger.info("Ricevuta chiamata %s %s", request.method, request.url.path)
    try:
        response = await call_next(request)
        response.headers["X-Request-ID"] = req_id
        return response
    finally:
        request_id_ctx.reset(token)


@app.get("/health")
def health(db: Session = Depends(get_db)):
    db.execute(text("SELECT 1"))
    return {"status": "ok"}


@app.post("/orders", response_model=OrderOut, status_code=201)
def create_order(
    body: OrderCreate,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    db: Session = Depends(get_db),
):
    order: OrderDB | None = None
    clean_key: str | None = None

    if idempotency_key is not None:
        clean_key = idempotency_key.strip()
        if not clean_key or len(clean_key) > 64:
            raise HTTPException(
                status_code=422,
                detail="L'header Idempotency-Key deve contenere tra 1 e 64 caratteri.",
            )

        existing = db.get(OrderDB, clean_key)
        if existing is not None:
            _assert_same_order_payload(existing, body)
            if existing.status != "PENDING":
                logger.info(
                    "Idempotency HIT lato client per order_id=%s (status=%s)",
                    existing.order_id,
                    existing.status,
                )
                return existing
            logger.info("Ripresa ordine PENDING per Idempotency-Key=%s", existing.order_id)
            order = existing

    if order is None:
        # 1. Validazione verso gli altri microservizi (REST)
        verify_user_exists(body.user_id)
        price, price_date = fetch_latest_price(body.symbol)

        total_amount = (price * Decimal(body.quantity)).quantize(
            Decimal("0.000001"), rounding=ROUND_HALF_UP
        )

        # 2. Persistenza iniziale in stato PENDING con order_id univoco (chiave di idempotenza)
        order_id = clean_key or str(uuid.uuid4())
        now = datetime.now(timezone.utc)
        order = OrderDB(
            order_id=order_id,
            user_id=body.user_id,
            symbol=body.symbol,
            side=body.side,
            quantity=body.quantity,
            price=price,
            price_date=price_date,
            total_amount=total_amount,
            status="PENDING",
            rejection_code=None,
            message="In attesa di applicazione sul portafoglio.",
            created_at=now,
            updated_at=now,
        )
        try:
            db.add(order)
            db.commit()
            db.refresh(order)
            logger.info(
                "Creato ordine %s (PENDING): user_id=%s %s %s x %s @ %s",
                order.order_id,
                order.user_id,
                order.side,
                order.quantity,
                order.symbol,
                order.price,
            )
        except IntegrityError:
            db.rollback()
            existing = db.get(OrderDB, order_id)
            if existing is None:
                raise HTTPException(
                    status_code=500,
                    detail="Errore di integrità durante il salvataggio dell'ordine.",
                )
            _assert_same_order_payload(existing, body)
            if existing.status != "PENDING":
                logger.info(
                    "Idempotency HIT concorrente per order_id=%s (status=%s)",
                    existing.order_id,
                    existing.status,
                )
                return existing
            order = existing

    # 3. Applicazione sul portafoglio via gRPC
    grpc_resp = apply_order_via_grpc(order)

    # 4. Aggiornamento dell'esito definitivo sul DB locale
    if grpc_resp.status == portfolio_pb2.APPLIED:
        order.status = "EXECUTED"
        order.rejection_code = None
    elif grpc_resp.status == portfolio_pb2.INSUFFICIENT_FUNDS:
        order.status = "REJECTED"
        order.rejection_code = "INSUFFICIENT_FUNDS"
    elif grpc_resp.status == portfolio_pb2.INSUFFICIENT_SHARES:
        order.status = "REJECTED"
        order.rejection_code = "INSUFFICIENT_SHARES"
    elif grpc_resp.status == portfolio_pb2.PORTFOLIO_NOT_FOUND:
        order.status = "REJECTED"
        order.rejection_code = "PORTFOLIO_NOT_FOUND"
    else:
        raise HTTPException(
            status_code=502,
            detail="Stato inatteso restituito da portfolio-service.",
        )

    order.message = grpc_resp.message or "OK"
    order.updated_at = datetime.now(timezone.utc)
    db.commit()
    db.refresh(order)

    logger.info(
        "Ordine %s concluso: status=%s rejection_code=%s",
        order.order_id,
        order.status,
        order.rejection_code,
    )
    return order


@app.get("/orders/{order_id}", response_model=OrderOut)
def get_order(order_id: str, db: Session = Depends(get_db)):
    order = db.get(OrderDB, order_id)
    if order is None:
        raise HTTPException(status_code=404, detail=f"Ordine {order_id} non trovato.")
    return order


@app.get("/users/{user_id}/orders", response_model=list[OrderOut])
def get_user_orders(user_id: int, db: Session = Depends(get_db)):
    return (
        db.query(OrderDB)
        .filter(OrderDB.user_id == user_id)
        .order_by(OrderDB.created_at.desc())
        .all()
    )
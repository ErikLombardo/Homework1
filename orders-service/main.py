import contextvars
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
import logging
import os
import re
import time
from typing import Literal
import uuid

from fastapi import Depends, FastAPI, Header, HTTPException, Request
import grpc
import httpx
from pydantic import BaseModel, ConfigDict, Field, field_validator
from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    Column,
    DateTime,
    Integer,
    Numeric,
    String,
    create_engine,
    text,
)
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session, declarative_base, sessionmaker

import portfolio_pb2
import portfolio_pb2_grpc

# --- CONFIGURAZIONE DA VARIABILI D'AMBIENTE ---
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

# --- LOGGING CON PROPAGAZIONE X-Request-ID ---
request_id_ctx: contextvars.ContextVar[str] = contextvars.ContextVar("req_id", default="-")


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

# --- DATABASE (SQLAlchemy) ---
engine = create_engine(DATABASE_URL, pool_pre_ping=True)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()


class OrderDB(Base):
    __tablename__ = "orders"

    order_id = Column(String(64), primary_key=True)
    user_id = Column(BigInteger, nullable=False, index=True)
    symbol = Column(String(15), nullable=False, index=True)
    side = Column(String(10), nullable=False)  # BUY | SELL
    quantity = Column(Integer, nullable=False)
    price = Column(Numeric(18, 6), nullable=False)
    price_date = Column(String(32), nullable=True)
    total_amount = Column(Numeric(18, 6), nullable=False)
    status = Column(String(16), nullable=False, default="PENDING")  # PENDING | EXECUTED | REJECTED
    rejection_code = Column(String(32), nullable=True)
    message = Column(String(255), nullable=False, default="")
    created_at = Column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
    )
    updated_at = Column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
    )

    __table_args__ = (
        CheckConstraint("side IN ('BUY', 'SELL')", name="ck_orders_side_valid"),
        CheckConstraint("quantity > 0", name="ck_orders_quantity_positive"),
        CheckConstraint("price > 0", name="ck_orders_price_positive"),
    )


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


# --- SCHEMI PYDANTIC (REST) ---
class OrderCreate(BaseModel):
    user_id: int = Field(..., gt=0)
    symbol: str = Field(..., min_length=1, max_length=15)
    side: Literal["BUY", "SELL"]
    quantity: int = Field(..., gt=0)

    @field_validator("symbol")
    @classmethod
    def normalize_symbol(cls, v: str) -> str:
        cleaned = v.strip().upper()
        if not SYMBOL_REGEX.match(cleaned):
            raise ValueError("Simbolo non valido (usa solo lettere, cifre, punti o trattini).")
        return cleaned


class OrderOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    order_id: str
    user_id: int
    symbol: str
    side: str
    quantity: int
    price: Decimal
    price_date: str | None
    total_amount: Decimal
    status: str
    rejection_code: str | None
    message: str
    created_at: datetime
    updated_at: datetime


# --- CLIENT HTTP E CANALE gRPC ---
users_client: httpx.Client | None = None
market_data_client: httpx.Client | None = None
grpc_channel: grpc.Channel | None = None
portfolio_stub: portfolio_pb2_grpc.PortfolioServiceStub | None = None


def _outgoing_headers() -> dict[str, str]:
    req_id = request_id_ctx.get()
    return {"X-Request-ID": req_id} if req_id != "-" else {}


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


def verify_user_exists(user_id: int) -> None:
    assert users_client is not None
    try:
        resp = users_client.get(f"/users/{user_id}", headers=_outgoing_headers())
    except httpx.TimeoutException:
        logger.error("Timeout chiamando users-service per user_id=%s", user_id)
        raise HTTPException(status_code=504, detail="Timeout verifica utente su users-service.")
    except httpx.RequestError as exc:
        logger.error("Errore di rete chiamando users-service: %s", exc)
        raise HTTPException(status_code=503, detail="Servizio utenti non raggiungibile.")

    if resp.status_code == 404:
        raise HTTPException(status_code=404, detail=f"Utente {user_id} non trovato.")
    if resp.status_code >= 400:
        logger.error("Risposta inattesa da users-service: HTTP %s", resp.status_code)
        raise HTTPException(status_code=502, detail="Errore nella verifica dell'utente.")


def fetch_latest_price(symbol: str) -> tuple[Decimal, str | None]:
    assert market_data_client is not None
    try:
        resp = market_data_client.get(
            f"/prices/{symbol}/latest", headers=_outgoing_headers()
        )
    except httpx.TimeoutException:
        logger.error("Timeout chiamando market-data-service per symbol=%s", symbol)
        raise HTTPException(status_code=504, detail="Timeout recupero prezzo da market-data-service.")
    except httpx.RequestError as exc:
        logger.error("Errore di rete chiamando market-data-service: %s", exc)
        raise HTTPException(status_code=503, detail="Servizio market-data non raggiungibile.")

    if resp.status_code == 404:
        raise HTTPException(
            status_code=404,
            detail=f"Nessun prezzo disponibile per il simbolo {symbol} su market-data-service.",
        )
    if resp.status_code >= 400:
        logger.error("Risposta inattesa da market-data-service: HTTP %s", resp.status_code)
        raise HTTPException(status_code=502, detail="Errore nel recupero del prezzo di mercato.")

    data = resp.json()
    raw_price = data.get("close") if data.get("close") is not None else data.get("price")
    if raw_price is None:
        logger.error("Payload market-data privo di campo prezzo: %s", data)
        raise HTTPException(status_code=502, detail="Risposta prezzi non valida da market-data-service.")

    try:
        price = Decimal(str(raw_price)).quantize(Decimal("0.000001"), rounding=ROUND_HALF_UP)
    except InvalidOperation:
        raise HTTPException(status_code=502, detail="Formato prezzo non valido da market-data-service.")

    if price <= 0:
        raise HTTPException(status_code=502, detail="Prezzo ricevuto non positivo.")

    raw_date = data.get("date") or data.get("trading_date") or data.get("price_date")
    price_date = str(raw_date) if raw_date is not None else None
    return price, price_date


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


# --- LIFESPAN ---
@asynccontextmanager
async def lifespan(app: FastAPI):
    global users_client, market_data_client, grpc_channel, portfolio_stub
    Base.metadata.create_all(bind=engine)

    timeout = httpx.Timeout(HTTP_TIMEOUT_SECONDS)
    users_client = httpx.Client(base_url=USERS_SERVICE_URL, timeout=timeout)
    market_data_client = httpx.Client(base_url=MARKET_DATA_SERVICE_URL, timeout=timeout)

    grpc_channel = grpc.insecure_channel(PORTFOLIO_GRPC_TARGET)
    portfolio_stub = portfolio_pb2_grpc.PortfolioServiceStub(grpc_channel)

    logger.info("orders-service avviato (REST :8000, gRPC target=%s)", PORTFOLIO_GRPC_TARGET)
    yield
    if grpc_channel is not None:
        grpc_channel.close()
    if market_data_client is not None:
        market_data_client.close()
    if users_client is not None:
        users_client.close()
    engine.dispose()


app = FastAPI(title="Orders Service", version="1.0.0", lifespan=lifespan)


# --- MIDDLEWARE X-Request-ID ---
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


# --- ENDPOINT REST ---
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
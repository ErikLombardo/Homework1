from concurrent import futures
import contextvars
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
import logging
import os
import re
import uuid

from fastapi import Depends, FastAPI, HTTPException, Request
import grpc
import httpx
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    Column,
    DateTime,
    ForeignKey,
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
INITIAL_CASH = Decimal(os.getenv("INITIAL_CASH", "10000.000000"))
GRPC_PORT = int(os.getenv("GRPC_PORT", "50051"))
HTTP_TIMEOUT_SECONDS = float(os.getenv("HTTP_TIMEOUT_SECONDS", "3.0"))

SYMBOL_REGEX = re.compile(r"^[A-Z0-9.\-]{1,15}$")

STATUS_TO_PROTO = {
    "APPLIED": portfolio_pb2.APPLIED,
    "INSUFFICIENT_FUNDS": portfolio_pb2.INSUFFICIENT_FUNDS,
    "INSUFFICIENT_SHARES": portfolio_pb2.INSUFFICIENT_SHARES,
    "PORTFOLIO_NOT_FOUND": portfolio_pb2.PORTFOLIO_NOT_FOUND,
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
        "%(asctime)s [%(levelname)s] [portfolio-service] [req_id=%(req_id)s] %(message)s"
    )
)
logger = logging.getLogger("portfolio-service")
logger.setLevel(logging.INFO)
logger.handlers = [handler]
logger.propagate = False

# --- DATABASE (SQLAlchemy) ---
engine = create_engine(DATABASE_URL, pool_pre_ping=True)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()


class PortfolioDB(Base):
    __tablename__ = "portfolios"

    user_id = Column(BigInteger, primary_key=True)
    cash = Column(Numeric(18, 6), nullable=False)
    status = Column(String(16), nullable=False, default="ACTIVE")  # ACTIVE | CLOSED
    created_at = Column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
    )

    __table_args__ = (
        CheckConstraint("cash >= 0", name="ck_portfolios_cash_non_negative"),
        CheckConstraint("status IN ('ACTIVE', 'CLOSED')", name="ck_portfolios_status_valid"),
    )


class PositionDB(Base):
    __tablename__ = "positions"

    user_id = Column(
        BigInteger,
        ForeignKey("portfolios.user_id", ondelete="CASCADE"),
        primary_key=True,
    )
    symbol = Column(String(15), primary_key=True)
    quantity = Column(Integer, nullable=False)

    __table_args__ = (
        CheckConstraint("quantity > 0", name="ck_positions_quantity_positive"),
    )


class AppliedOrderDB(Base):
    __tablename__ = "applied_orders"

    order_id = Column(String(64), primary_key=True)
    user_id = Column(BigInteger, nullable=False, index=True)
    symbol = Column(String(15), nullable=False)
    side = Column(String(10), nullable=False)
    quantity = Column(Integer, nullable=False)
    price = Column(Numeric(18, 6), nullable=False)
    status = Column(String(32), nullable=False)  # APPLIED | INSUFFICIENT_FUNDS | INSUFFICIENT_SHARES | PORTFOLIO_NOT_FOUND
    message = Column(String(255), nullable=False, default="OK")
    processed_at = Column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
    )


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


# --- SCHEMI PYDANTIC (REST) ---
class PortfolioCreate(BaseModel):
    user_id: int = Field(..., gt=0)


class PositionOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    symbol: str
    quantity: int


class PortfolioOut(BaseModel):
    user_id: int
    cash: Decimal
    currency: str = "USD"
    status: str
    created_at: datetime
    positions: list[PositionOut]


class PortfolioCloseOut(BaseModel):
    user_id: int
    status: str
    refunded_cash: Decimal
    currency: str = "USD"


# --- CLIENT HTTP VERSO USERS-SERVICE ---
users_client: httpx.Client | None = None
grpc_server: grpc.Server | None = None


def verify_user_exists(user_id: int) -> None:
    assert users_client is not None
    req_id = request_id_ctx.get()
    headers = {"X-Request-ID": req_id} if req_id != "-" else {}
    try:
        resp = users_client.get(f"/users/{user_id}", headers=headers)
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


# --- SERVIZIO gRPC (CHIAMATO DA ORDERS-SERVICE) ---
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


# --- LIFESPAN (DB + CLIENT HTTP + SERVER gRPC) ---
@asynccontextmanager
async def lifespan(app: FastAPI):
    global users_client, grpc_server
    Base.metadata.create_all(bind=engine)

    users_client = httpx.Client(
        base_url=USERS_SERVICE_URL,
        timeout=httpx.Timeout(HTTP_TIMEOUT_SECONDS),
    )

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
    yield
    if grpc_server is not None:
        grpc_server.stop(grace=5)
    if users_client is not None:
        users_client.close()
    engine.dispose()


app = FastAPI(title="Portfolio Service", version="1.0.0", lifespan=lifespan)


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


@app.post("/portfolios", response_model=PortfolioOut, status_code=201)
def create_portfolio(body: PortfolioCreate, db: Session = Depends(get_db)):
    verify_user_exists(body.user_id)

    portfolio = PortfolioDB(user_id=body.user_id, cash=INITIAL_CASH, status="ACTIVE")
    try:
        db.add(portfolio)
        db.commit()
        db.refresh(portfolio)
    except IntegrityError:
        db.rollback()
        logger.warning("Tentativo di apertura secondo portafoglio per user_id=%s", body.user_id)
        raise HTTPException(
            status_code=409,
            detail=f"L'utente {body.user_id} possiede già un portafoglio.",
        )

    logger.info("Portafoglio aperto: user_id=%s, cash=%s USD", portfolio.user_id, portfolio.cash)
    return PortfolioOut(
        user_id=portfolio.user_id,
        cash=portfolio.cash,
        status=portfolio.status,
        created_at=portfolio.created_at,
        positions=[],
    )


@app.get("/portfolios/{user_id}", response_model=PortfolioOut)
def get_portfolio(user_id: int, db: Session = Depends(get_db)):
    portfolio = db.get(PortfolioDB, user_id)
    if portfolio is None:
        raise HTTPException(status_code=404, detail=f"Portafoglio non trovato per user_id={user_id}.")

    positions = (
        db.query(PositionDB)
        .filter(PositionDB.user_id == user_id)
        .order_by(PositionDB.symbol)
        .all()
    )
    return PortfolioOut(
        user_id=portfolio.user_id,
        cash=portfolio.cash,
        status=portfolio.status,
        created_at=portfolio.created_at,
        positions=positions,
    )


@app.post("/portfolios/{user_id}/close", response_model=PortfolioCloseOut)
def close_portfolio(user_id: int, db: Session = Depends(get_db)):
    portfolio = (
        db.query(PortfolioDB)
        .filter(PortfolioDB.user_id == user_id)
        .with_for_update()
        .first()
    )
    if portfolio is None:
        raise HTTPException(
            status_code=404,
            detail=f"Portafoglio non trovato per user_id={user_id}.",
        )

    if portfolio.status == "CLOSED":
        logger.info("Chiusura richiesta su portafoglio già CLOSED per user_id=%s", user_id)
        return PortfolioCloseOut(
            user_id=portfolio.user_id,
            status=portfolio.status,
            refunded_cash=Decimal("0.000000"),
        )

    open_positions_count = (
        db.query(PositionDB)
        .filter(PositionDB.user_id == user_id, PositionDB.quantity > 0)
        .count()
    )
    if open_positions_count > 0:
        logger.warning(
            "Chiusura portafoglio rifiutata per user_id=%s: %d posizioni ancora aperte",
            user_id,
            open_positions_count,
        )
        raise HTTPException(
            status_code=409,
            detail=(
                f"Impossibile chiudere il portafoglio di user_id={user_id}: "
                f"sono presenti {open_positions_count} posizioni aperte."
            ),
        )

    refunded_cash = portfolio.cash
    portfolio.cash = Decimal("0.000000")
    portfolio.status = "CLOSED"
    db.commit()
    db.refresh(portfolio)

    logger.info(
        "Portafoglio chiuso: user_id=%s, refunded_cash=%s USD, cash_after=%s USD",
        portfolio.user_id,
        refunded_cash,
        portfolio.cash,
    )
    return PortfolioCloseOut(
        user_id=portfolio.user_id,
        status=portfolio.status,
        refunded_cash=refunded_cash,
    )
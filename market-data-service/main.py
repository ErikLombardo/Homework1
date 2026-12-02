import contextvars
import logging
import os
import re
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
 
import httpx
from fastapi import Depends, FastAPI, HTTPException, Query, Request
from pydantic import BaseModel, ConfigDict
from sqlalchemy import Column, DateTime, Index, Integer, Numeric, String, create_engine, desc
from sqlalchemy.orm import Session, declarative_base, sessionmaker
 
# --- CONFIGURAZIONE DA VARIABILI D'AMBIENTE ---
DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://app_user:password@market-data-db:5432/market_data_db",
)
TWELVE_DATA_API_KEY = os.getenv("TWELVE_DATA_API_KEY", "").strip()
TWELVE_DATA_BASE_URL = os.getenv("TWELVE_DATA_BASE_URL", "https://api.twelvedata.com")
CACHE_TTL_SECONDS = int(os.getenv("CACHE_TTL_SECONDS", "60"))
HTTP_TIMEOUT_SECONDS = float(os.getenv("HTTP_TIMEOUT_SECONDS", "5.0"))
 
SYMBOL_REGEX = re.compile(r"^[A-Z0-9.\-]{1,15}$")
 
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
        "%(asctime)s [%(levelname)s] [market-data-service] [req_id=%(req_id)s] %(message)s"
    )
)
logger = logging.getLogger("market-data-service")
logger.setLevel(logging.INFO)
logger.handlers = [handler]
logger.propagate = False
 
# --- DATABASE (SQLAlchemy) ---
engine = create_engine(DATABASE_URL, pool_pre_ping=True)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()
 
 
class PriceQuote(Base):
    __tablename__ = "price_quotes"
 
    id = Column(Integer, primary_key=True, index=True)
    symbol = Column(String(15), nullable=False, index=True)
    price = Column(Numeric(18, 6), nullable=False)
    source = Column(String(32), nullable=False, default="twelvedata")
    fetched_at = Column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
    )
 
    __table_args__ = (
        Index("ix_price_quotes_symbol_fetched_at", "symbol", desc("fetched_at")),
    )
 
 
def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()
 
 
# --- SCHEMI PYDANTIC ---
class PriceResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)
 
    symbol: str
    price: Decimal
    source: str
    fetched_at: datetime
    cached: bool
 
 
class QuoteHistoryItem(BaseModel):
    model_config = ConfigDict(from_attributes=True)
 
    id: int
    symbol: str
    price: Decimal
    source: str
    fetched_at: datetime
 
 
# --- LIFESPAN (DB + HTTP CLIENT CONDIVISO) ---
http_client: httpx.Client | None = None
 
 
@asynccontextmanager
async def lifespan(app: FastAPI):
    global http_client
    Base.metadata.create_all(bind=engine)
    http_client = httpx.Client(
        base_url=TWELVE_DATA_BASE_URL,
        timeout=httpx.Timeout(HTTP_TIMEOUT_SECONDS),
    )
    if not TWELVE_DATA_API_KEY:
        logger.warning("TWELVE_DATA_API_KEY non impostata: le chiamate esterne falliranno.")
    logger.info("market-data-service avviato (CACHE_TTL_SECONDS=%s)", CACHE_TTL_SECONDS)
    yield
    if http_client is not None:
        http_client.close()
 
 
app = FastAPI(title="Market Data Service", version="1.0.0", lifespan=lifespan)
 
 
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
 
 
# --- HELPER ---
def normalize_symbol(raw_symbol: str) -> str:
    symbol = raw_symbol.strip().upper()
    if not SYMBOL_REGEX.match(symbol):
        raise HTTPException(
            status_code=422,
            detail="Simbolo non valido: usare 1-15 caratteri alfanumerici (es. AAPL, MSFT, BRK.B).",
        )
    return symbol
 
 
def fetch_price_from_twelvedata(symbol: str) -> Decimal:
    if not TWELVE_DATA_API_KEY:
        logger.error("Impossibile interrogare Twelve Data: TWELVE_DATA_API_KEY mancante")
        raise HTTPException(status_code=503, detail="Servizio market data non configurato (API key mancante).")
 
    assert http_client is not None
    try:
        resp = http_client.get(
            "/price",
            params={"symbol": symbol, "apikey": TWELVE_DATA_API_KEY},
        )
    except httpx.TimeoutException:
        logger.error("Timeout chiamando Twelve Data per %s", symbol)
        raise HTTPException(status_code=504, detail="Timeout del provider esterno Twelve Data.")
    except httpx.RequestError as exc:
        logger.error("Errore di rete chiamando Twelve Data per %s: %s", symbol, exc)
        raise HTTPException(status_code=503, detail="Provider esterno Twelve Data non raggiungibile.")
 
    try:
        payload = resp.json()
    except ValueError:
        logger.error("Risposta non JSON da Twelve Data (HTTP %s)", resp.status_code)
        raise HTTPException(status_code=502, detail="Risposta malformata dal provider esterno.")
 
    # Twelve Data puo' restituire HTTP 200 con status="error" nel body JSON
    if resp.status_code >= 400 or payload.get("status") == "error":
        provider_code = int(payload.get("code", resp.status_code or 502))
        provider_msg = payload.get("message", "Errore sconosciuto da Twelve Data")
        logger.warning("Errore Twelve Data per %s (code=%s): %s", symbol, provider_code, provider_msg)
 
        if provider_code in (400, 404):
            raise HTTPException(status_code=404, detail=f"Ticker '{symbol}' non trovato su Twelve Data.")
        if provider_code == 429:
            raise HTTPException(status_code=429, detail="Rate limit Twelve Data superato, riprova tra poco.")
        if provider_code in (401, 403):
            raise HTTPException(status_code=502, detail="Autenticazione verso il provider esterno fallita.")
        raise HTTPException(status_code=502, detail="Errore dal provider esterno Twelve Data.")
 
    raw_price = payload.get("price")
    if raw_price is None:
        logger.error("Campo 'price' assente nella risposta Twelve Data per %s: %s", symbol, payload)
        raise HTTPException(status_code=502, detail="Prezzo assente nella risposta del provider esterno.")
 
    try:
        price = Decimal(str(raw_price))
    except InvalidOperation:
        logger.error("Valore prezzo non numerico ricevuto per %s: %s", symbol, raw_price)
        raise HTTPException(status_code=502, detail="Formato prezzo non valido dal provider esterno.")
 
    if price <= 0:
        raise HTTPException(status_code=502, detail="Prezzo non valido ricevuto dal provider esterno.")
 
    return price
 
 
# --- ENDPOINT ---
@app.get("/health")
def health():
    return {"status": "ok"}
 
 
@app.get("/prices/{symbol}", response_model=PriceResponse)
def get_latest_price(
    symbol: str,
    force_refresh: bool = Query(default=False, description="Se true, ignora la cache e interroga Twelve Data"),
    db: Session = Depends(get_db),
):
    clean_symbol = normalize_symbol(symbol)
    now = datetime.now(timezone.utc)
 
    if not force_refresh:
        latest = (
            db.query(PriceQuote)
            .filter(PriceQuote.symbol == clean_symbol)
            .order_by(desc(PriceQuote.fetched_at))
            .first()
        )
        if latest and (now - latest.fetched_at) <= timedelta(seconds=CACHE_TTL_SECONDS):
            logger.info("Cache HIT per %s: price=%s", clean_symbol, latest.price)
            return PriceResponse(
                symbol=latest.symbol,
                price=latest.price,
                source=latest.source,
                fetched_at=latest.fetched_at,
                cached=True,
            )
 
    logger.info("Cache MISS per %s (force_refresh=%s): interrogo Twelve Data", clean_symbol, force_refresh)
    price = fetch_price_from_twelvedata(clean_symbol)
 
    quote = PriceQuote(
        symbol=clean_symbol,
        price=price,
        source="twelvedata",
        fetched_at=datetime.now(timezone.utc),
    )
    db.add(quote)
    db.commit()
    db.refresh(quote)
 
    logger.info("Salvata quotazione %s=%s (id=%s)", quote.symbol, quote.price, quote.id)
    return PriceResponse(
        symbol=quote.symbol,
        price=quote.price,
        source=quote.source,
        fetched_at=quote.fetched_at,
        cached=False,
    )
 
 
@app.get("/prices/{symbol}/history", response_model=list[QuoteHistoryItem])
def get_price_history(
    symbol: str,
    limit: int = Query(default=20, ge=1, le=100),
    db: Session = Depends(get_db),
):
    clean_symbol = normalize_symbol(symbol)
    rows = (
        db.query(PriceQuote)
        .filter(PriceQuote.symbol == clean_symbol)
        .order_by(desc(PriceQuote.fetched_at))
        .limit(limit)
        .all()
    )
    if not rows:
        raise HTTPException(status_code=404, detail=f"Nessuno storico salvato per '{clean_symbol}'.")
    return rows
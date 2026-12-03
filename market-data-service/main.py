import asyncio
import contextvars
import logging
import os
import re
import time
import uuid
from contextlib import asynccontextmanager
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
from zoneinfo import ZoneInfo

import httpx
from fastapi import Depends, FastAPI, HTTPException, Query, Request, Response
from pydantic import BaseModel, ConfigDict
from sqlalchemy import BigInteger, Column, Date, DateTime, Integer, Numeric, String, create_engine, desc
from sqlalchemy.orm import Session, declarative_base, sessionmaker

# --- CONFIGURAZIONE DA VARIABILI D'AMBIENTE ---
DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://user:password@market-data-db:5432/market_data_db",
)
USERS_SERVICE_URL = os.getenv("USERS_SERVICE_URL", "http://users-service:8000")
TWELVE_DATA_API_KEY = os.getenv("TWELVE_DATA_API_KEY", "").strip()
TWELVE_DATA_BASE_URL = os.getenv("TWELVE_DATA_BASE_URL", "https://api.twelvedata.com")
DEFAULT_HISTORY_DAYS = int(os.getenv("DEFAULT_HISTORY_DAYS", "15"))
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


# Tabella ponte che collega un utente (user_id) a un titolo (symbol)
class WatchlistItem(Base):
    __tablename__ = "watchlist"

    user_id = Column(Integer, primary_key=True)
    symbol = Column(String(15), primary_key=True)
    created_at = Column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
    )


# Tabella prezzi giornalieri OHLCV: una riga per simbolo e data
class DailyPrice(Base):
    __tablename__ = "daily_prices"

    symbol = Column(String(15), primary_key=True)
    date = Column(Date, primary_key=True)
    open = Column(Numeric(18, 6), nullable=False)
    high = Column(Numeric(18, 6), nullable=False)
    low = Column(Numeric(18, 6), nullable=False)
    close = Column(Numeric(18, 6), nullable=False)
    volume = Column(BigInteger, nullable=False)


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


# --- SCHEMI PYDANTIC (Input / Output) ---
class WatchlistCreate(BaseModel):
    user_id: int
    symbol: str


class WatchlistOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    user_id: int
    symbol: str
    days_loaded: int


class DailyBarOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    symbol: str
    date: date
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: int


class AveragePriceOut(BaseModel):
    symbol: str
    requested_days: int
    actual_days_used: int
    average_close: Decimal


# --- CLIENT HTTP CONDIVISI E TIMER GIORNALIERO ---
td_client: httpx.Client | None = None
users_client: httpx.Client | None = None


async def daily_market_sync_loop():
    """Controlla ogni minuto l'orario italiano; alle 22:15 (dopo chiusura NYSE) aggiorna i prezzi."""
    rome_tz = ZoneInfo("Europe/Rome")
    last_sync_date: date | None = None

    while True:
        await asyncio.sleep(60)
        now_rome = datetime.now(rome_tz)
        if now_rome.hour == 22 and now_rome.minute == 15 and last_sync_date != now_rome.date():
            last_sync_date = now_rome.date()
            logger.info("Avvio raccolta giornaliera automatica dopo chiusura NYSE...")
            await asyncio.to_thread(sync_all_watchlist_symbols)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global td_client, users_client
    Base.metadata.create_all(bind=engine)

    td_client = httpx.Client(
        base_url=TWELVE_DATA_BASE_URL,
        timeout=httpx.Timeout(HTTP_TIMEOUT_SECONDS),
    )
    users_client = httpx.Client(
        base_url=USERS_SERVICE_URL,
        timeout=httpx.Timeout(2.0),
    )

    if not TWELVE_DATA_API_KEY:
        logger.warning("TWELVE_DATA_API_KEY non impostata: le chiamate esterne falliranno.")

    sync_task = asyncio.create_task(daily_market_sync_loop())
    logger.info("market-data-service avviato (DEFAULT_HISTORY_DAYS=%s)", DEFAULT_HISTORY_DAYS)
    yield
    sync_task.cancel()
    if td_client is not None:
        td_client.close()
    if users_client is not None:
        users_client.close()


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


def verify_user_exists(user_id: int) -> None:
    """Chiama users-service via REST propagando X-Request-ID per verificare che l'utente esista."""
    assert users_client is not None
    req_id = request_id_ctx.get()
    try:
        resp = users_client.get(
            f"/users/{user_id}",
            headers={"X-Request-ID": req_id},
        )
    except httpx.TimeoutException:
        logger.error("Timeout chiamando users-service per user_id=%s", user_id)
        raise HTTPException(status_code=504, detail="Timeout chiamando users-service.")
    except httpx.RequestError as exc:
        logger.error("Errore di rete chiamando users-service: %s", exc)
        raise HTTPException(status_code=503, detail="Servizio utenti non raggiungibile.")

    if resp.status_code == 404:
        raise HTTPException(status_code=404, detail=f"Utente {user_id} non trovato.")
    if resp.status_code >= 400:
        raise HTTPException(status_code=502, detail="Errore nella verifica dell'utente.")


def fetch_and_store_ohlcv(symbol: str, days: int, db: Session) -> int:
    """Scarica gli ultimi 'days' giorni OHLCV da Twelve Data (/time_series) e li salva nel DB."""
    if not TWELVE_DATA_API_KEY:
        raise HTTPException(status_code=503, detail="TWELVE_DATA_API_KEY mancante.")

    assert td_client is not None
    try:
        resp = td_client.get(
            "/time_series",
            params={
                "symbol": symbol,
                "interval": "1day",
                "outputsize": days,
                "apikey": TWELVE_DATA_API_KEY,
            },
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
        raise HTTPException(status_code=502, detail="Risposta malformata dal provider esterno.")

    if resp.status_code >= 400 or payload.get("status") == "error":
        provider_code = int(payload.get("code", resp.status_code or 502))
        provider_msg = payload.get("message", "Errore sconosciuto da Twelve Data")
        logger.warning("Errore Twelve Data per %s (code=%s): %s", symbol, provider_code, provider_msg)

        if provider_code in (400, 404):
            raise HTTPException(status_code=404, detail=f"Ticker '{symbol}' non trovato su Twelve Data.")
        if provider_code == 429:
            raise HTTPException(status_code=429, detail="Rate limit Twelve Data superato, riprova tra poco.")
        raise HTTPException(status_code=502, detail="Errore dal provider esterno Twelve Data.")

    values = payload.get("values")
    if not values:
        raise HTTPException(status_code=404, detail=f"Nessun dato storico disponibile per '{symbol}'.")

    saved_count = 0
    for bar in values:
        try:
            bar_date = date.fromisoformat(str(bar["datetime"])[:10])
            open_p = Decimal(str(bar["open"]))
            high_p = Decimal(str(bar["high"]))
            low_p = Decimal(str(bar["low"]))
            close_p = Decimal(str(bar["close"]))
            vol = int(float(bar.get("volume", 0)))
        except (KeyError, ValueError, InvalidOperation) as exc:
            logger.error("Riga OHLCV malformata per %s: %s (%s)", symbol, bar, exc)
            continue

        # db.merge() aggiorna se (symbol, date) esiste già, altrimenti inserisce (Idempotenza)
        db.merge(
            DailyPrice(
                symbol=symbol,
                date=bar_date,
                open=open_p,
                high=high_p,
                low=low_p,
                close=close_p,
                volume=vol,
            )
        )
        saved_count += 1

    db.commit()
    logger.info("Salvate %s giornate OHLCV per %s", saved_count, symbol)
    return saved_count


def sync_all_watchlist_symbols() -> int:
    """Aggiorna gli ultimi 5 giorni di tutti i simboli unici presenti nelle watchlist."""
    db = SessionLocal()
    try:
        symbols = [row[0] for row in db.query(WatchlistItem.symbol).distinct().all()]
        updated = 0
        for i, sym in enumerate(symbols):
            try:
                fetch_and_store_ohlcv(sym, days=5, db=db)
                updated += 1
            except HTTPException as exc:
                logger.error("Sync fallita per %s: %s", sym, exc.detail)
            # Pausa di 8s per rispettare il limite free di Twelve Data (max 8 chiamate/minuto)
            if i < len(symbols) - 1:
                time.sleep(8)
        return updated
    finally:
        db.close()


# --- ENDPOINT ---
@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/watchlist", response_model=WatchlistOut, status_code=201)
def add_to_watchlist(
    item: WatchlistCreate,
    days: int = Query(default=DEFAULT_HISTORY_DAYS, ge=1, le=30),
    db: Session = Depends(get_db),
):
    clean_symbol = normalize_symbol(item.symbol)

    # 1. Verifica su users-service che l'utente esista davvero
    verify_user_exists(item.user_id)

    # 2. Scarica gli ultimi N giorni (default 15) con i 5 attributi OHLCV
    loaded = fetch_and_store_ohlcv(clean_symbol, days=days, db=db)

    # 3. Collega l'utente al simbolo nella tabella watchlist
    db.merge(WatchlistItem(user_id=item.user_id, symbol=clean_symbol))
    db.commit()
    logger.info("Aggiunto %s alla watchlist di user_id=%s", clean_symbol, item.user_id)

    return WatchlistOut(user_id=item.user_id, symbol=clean_symbol, days_loaded=loaded)


@app.get("/watchlist/{user_id}", response_model=list[str])
def get_user_watchlist(user_id: int, db: Session = Depends(get_db)):
    rows = db.query(WatchlistItem.symbol).filter(WatchlistItem.user_id == user_id).all()
    return [r[0] for r in rows]


@app.delete("/watchlist/{user_id}/{symbol}", status_code=204)
def remove_from_watchlist(user_id: int, symbol: str, db: Session = Depends(get_db)):
    clean_symbol = normalize_symbol(symbol)
    entry = db.get(WatchlistItem, (user_id, clean_symbol))
    if not entry:
        raise HTTPException(status_code=404, detail="Simbolo non trovato nella watchlist dell'utente.")
    db.delete(entry)
    db.commit()
    return Response(status_code=204)


@app.get("/prices/{symbol}/latest", response_model=DailyBarOut)
def get_latest_close(symbol: str, db: Session = Depends(get_db)):
    clean_symbol = normalize_symbol(symbol)
    latest = (
        db.query(DailyPrice)
        .filter(DailyPrice.symbol == clean_symbol)
        .order_by(desc(DailyPrice.date))
        .first()
    )
    if not latest:
        raise HTTPException(
            status_code=404,
            detail=f"Nessun prezzo salvato per '{clean_symbol}'. Aggiungilo prima a una watchlist.",
        )
    return latest


@app.get("/prices/{symbol}/average", response_model=AveragePriceOut)
def get_average_close(
    symbol: str,
    days: int = Query(default=5, ge=1, le=30),
    db: Session = Depends(get_db),
):
    clean_symbol = normalize_symbol(symbol)
    rows = (
        db.query(DailyPrice)
        .filter(DailyPrice.symbol == clean_symbol)
        .order_by(desc(DailyPrice.date))
        .limit(days)
        .all()
    )
    if not rows:
        raise HTTPException(status_code=404, detail=f"Nessun prezzo salvato per '{clean_symbol}'.")

    total = sum((r.close for r in rows), Decimal("0"))
    avg = (total / Decimal(len(rows))).quantize(Decimal("0.000001"))

    return AveragePriceOut(
        symbol=clean_symbol,
        requested_days=days,
        actual_days_used=len(rows),
        average_close=avg,
    )


@app.get("/prices/{symbol}/history", response_model=list[DailyBarOut])
def get_price_history(
    symbol: str,
    limit: int = Query(default=15, ge=1, le=100),
    db: Session = Depends(get_db),
):
    clean_symbol = normalize_symbol(symbol)
    rows = (
        db.query(DailyPrice)
        .filter(DailyPrice.symbol == clean_symbol)
        .order_by(desc(DailyPrice.date))
        .limit(limit)
        .all()
    )
    if not rows:
        raise HTTPException(status_code=404, detail=f"Nessuno storico salvato per '{clean_symbol}'.")
    return rows


@app.post("/prices/sync")
def manual_daily_sync():
    """Endpoint di utilità per simulare manualmente la raccolta giornaliera delle 22:15."""
    updated = sync_all_watchlist_symbols()
    return {"status": "ok", "symbols_updated": updated}
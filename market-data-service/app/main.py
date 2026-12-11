import asyncio
from contextlib import asynccontextmanager
from decimal import Decimal
import uuid

from fastapi import Depends, FastAPI, HTTPException, Query, Request, Response
from sqlalchemy import desc, text
from sqlalchemy.orm import Session

from app.config import DEFAULT_HISTORY_DAYS, TWELVE_DATA_API_KEY
from app.logger import logger, request_id_ctx
from app.db import Base, engine, get_db
from app.market import (
    close_td_client,
    daily_market_sync_loop,
    fetch_and_store_ohlcv,
    init_td_client,
    normalize_symbol,
    sync_all_watchlist_symbols,
)
from app.models import DailyPrice, WatchlistItem
from app.schemas import AveragePriceOut, DailyBarOut, WatchlistCreate, WatchlistOut
from app.users import close_users_client, init_users_client, verify_user_exists


@asynccontextmanager
async def lifespan(app: FastAPI):
    Base.metadata.create_all(bind=engine)
    init_td_client()
    init_users_client()

    if not TWELVE_DATA_API_KEY:
        logger.warning("TWELVE_DATA_API_KEY non impostata: le chiamate esterne falliranno.")

    sync_task = asyncio.create_task(daily_market_sync_loop())
    logger.info("market-data-service avviato (DEFAULT_HISTORY_DAYS=%s)", DEFAULT_HISTORY_DAYS)
    yield
    sync_task.cancel()
    close_td_client()
    close_users_client()
    engine.dispose()


app = FastAPI(title="Market Data Service", version="1.0.0", lifespan=lifespan)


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


@app.post("/watchlist", response_model=WatchlistOut, status_code=201)
def add_to_watchlist(
    item: WatchlistCreate,
    days: int = Query(default=DEFAULT_HISTORY_DAYS, ge=1, le=30),
    db: Session = Depends(get_db),
):
    clean_symbol = normalize_symbol(item.symbol)
    verify_user_exists(item.user_id)
    loaded = fetch_and_store_ohlcv(clean_symbol, days=days, db=db)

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
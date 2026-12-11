import asyncio
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
import time
from zoneinfo import ZoneInfo

from fastapi import HTTPException
import httpx
from sqlalchemy.orm import Session

from app.config import (
    HTTP_TIMEOUT_SECONDS,
    SYMBOL_REGEX,
    TWELVE_DATA_API_KEY,
    TWELVE_DATA_BASE_URL,
)
from app.logger import logger
from app.db import SessionLocal
from app.models import DailyPrice, WatchlistItem

td_client: httpx.Client | None = None


def init_td_client() -> None:
    global td_client
    td_client = httpx.Client(
        base_url=TWELVE_DATA_BASE_URL,
        timeout=httpx.Timeout(HTTP_TIMEOUT_SECONDS),
    )


def close_td_client() -> None:
    global td_client
    if td_client is not None:
        td_client.close()
        td_client = None


def normalize_symbol(raw_symbol: str) -> str:
    symbol = raw_symbol.strip().upper()
    if not SYMBOL_REGEX.match(symbol):
        raise HTTPException(
            status_code=422,
            detail="Simbolo non valido: usare 1-15 caratteri alfanumerici (es. AAPL, MSFT, BRK.B).",
        )
    return symbol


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
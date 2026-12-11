from decimal import Decimal, InvalidOperation, ROUND_HALF_UP

from fastapi import HTTPException
import httpx

from app.config import HTTP_TIMEOUT_SECONDS, MARKET_DATA_SERVICE_URL
from app.logger import get_outgoing_headers, logger

market_data_client: httpx.Client | None = None


def init_market_data_client() -> None:
    global market_data_client
    market_data_client = httpx.Client(
        base_url=MARKET_DATA_SERVICE_URL,
        timeout=httpx.Timeout(HTTP_TIMEOUT_SECONDS),
    )


def close_market_data_client() -> None:
    global market_data_client
    if market_data_client is not None:
        market_data_client.close()
        market_data_client = None


def fetch_latest_price(symbol: str) -> tuple[Decimal, str | None]:
    assert market_data_client is not None
    try:
        resp = market_data_client.get(
            f"/prices/{symbol}/latest", headers=get_outgoing_headers()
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
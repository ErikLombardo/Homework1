from decimal import Decimal, InvalidOperation

from fastapi import HTTPException
import httpx

from app.config import HTTP_TIMEOUT_SECONDS, PORTFOLIO_SERVICE_URL
from app.logger import logger, request_id_ctx

portfolio_client: httpx.Client | None = None


def init_portfolio_client() -> None:
    global portfolio_client
    portfolio_client = httpx.Client(
        base_url=PORTFOLIO_SERVICE_URL,
        timeout=httpx.Timeout(HTTP_TIMEOUT_SECONDS),
    )


def close_portfolio_client() -> None:
    global portfolio_client
    if portfolio_client is not None:
        portfolio_client.close()
        portfolio_client = None


def close_user_portfolio(user_id: int) -> tuple[bool, Decimal]:
    """Chiude il portafoglio su portfolio-service e restituisce (had_portfolio, refunded_cash)."""
    assert portfolio_client is not None
    req_id = request_id_ctx.get()
    headers = {"X-Request-ID": req_id} if req_id != "-" else {}
    try:
        resp = portfolio_client.post(f"/portfolios/{user_id}/close", headers=headers)
    except httpx.TimeoutException:
        logger.error("Timeout chiamando portfolio-service per chiusura user_id=%s", user_id)
        raise HTTPException(
            status_code=504,
            detail="Timeout chiusura portafoglio su portfolio-service.",
        )
    except httpx.RequestError as exc:
        logger.error("Errore di rete chiamando portfolio-service: %s", exc)
        raise HTTPException(
            status_code=503,
            detail="Servizio portafoglio non raggiungibile; cancellazione utente annullata.",
        )

    if resp.status_code == 404:
        return False, Decimal("0.000000")

    if resp.status_code == 409:
        try:
            detail = resp.json().get("detail")
        except ValueError:
            detail = None
        raise HTTPException(
            status_code=409,
            detail=detail or "Impossibile cancellare l'utente: il portafoglio ha posizioni aperte.",
        )

    if resp.status_code >= 400:
        logger.error("Risposta inattesa da portfolio-service: HTTP %s", resp.status_code)
        raise HTTPException(
            status_code=502,
            detail="Errore nella chiusura del portafoglio su portfolio-service.",
        )

    try:
        data = resp.json()
        refunded_cash = Decimal(str(data["refunded_cash"]))
    except (ValueError, KeyError, InvalidOperation):
        logger.error("Payload inatteso da portfolio-service: %s", resp.text)
        raise HTTPException(
            status_code=502,
            detail="Risposta non valida da portfolio-service durante la chiusura del portafoglio.",
        )

    return True, refunded_cash
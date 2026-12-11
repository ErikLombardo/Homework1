from fastapi import HTTPException
import httpx

from app.config import HTTP_TIMEOUT_SECONDS, USERS_SERVICE_URL
from app.logger import logger, request_id_ctx

users_client: httpx.Client | None = None


def init_users_client() -> None:
    global users_client
    users_client = httpx.Client(
        base_url=USERS_SERVICE_URL,
        timeout=httpx.Timeout(HTTP_TIMEOUT_SECONDS),
    )


def close_users_client() -> None:
    global users_client
    if users_client is not None:
        users_client.close()
        users_client = None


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
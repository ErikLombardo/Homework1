from contextlib import asynccontextmanager
from contextvars import ContextVar
from decimal import Decimal, InvalidOperation
import logging
import os
import uuid

from fastapi import Depends, FastAPI, HTTPException, Request
import httpx
from pydantic import BaseModel, ConfigDict, EmailStr
from sqlalchemy import Column, Integer, String, create_engine, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session, declarative_base, sessionmaker

# --- CONFIGURAZIONE DA VARIABILI D'AMBIENTE ---
DATABASE_URL = os.environ["DATABASE_URL"]
PORTFOLIO_SERVICE_URL = os.environ["PORTFOLIO_SERVICE_URL"]
HTTP_TIMEOUT_SECONDS = float(os.getenv("HTTP_TIMEOUT_SECONDS", "3.0"))

# 1. TRACCIAMENTO REQUEST-ID E LOGGING
request_id_ctx: ContextVar[str] = ContextVar("request_id", default="-")


class RequestIdFilter(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        record.request_id = request_id_ctx.get()
        return True


handler = logging.StreamHandler()
handler.addFilter(RequestIdFilter())
handler.setFormatter(
    logging.Formatter(
        "%(asctime)s [%(levelname)s] [users-service] [req_id=%(request_id)s] %(message)s"
    )
)
logger = logging.getLogger("users-service")
logger.setLevel(logging.INFO)
logger.handlers = [handler]
logger.propagate = False

# 2. DATABASE E CONNECTION POOL
engine = create_engine(DATABASE_URL, pool_pre_ping=True)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()


class UserDB(Base):
    __tablename__ = "users"
    id = Column(Integer, primary_key=True)
    email = Column(String(255), unique=True, nullable=False)


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


# 3. SCHEMI PYDANTIC (Input / Output)
class UserCreate(BaseModel):
    email: EmailStr


class UserOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: int
    email: EmailStr


class UserDeleteOut(BaseModel):
    user_id: int
    had_portfolio: bool
    refunded_cash: Decimal
    currency: str = "USD"


# 4. CLIENT HTTP VERSO PORTFOLIO-SERVICE
portfolio_client: httpx.Client | None = None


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


# 5. CICLO DI VITA DELL'APP
@asynccontextmanager
async def lifespan(app: FastAPI):
    global portfolio_client
    Base.metadata.create_all(bind=engine)
    portfolio_client = httpx.Client(
        base_url=PORTFOLIO_SERVICE_URL,
        timeout=httpx.Timeout(HTTP_TIMEOUT_SECONDS),
    )
    logger.info("users-service avviato (PORTFOLIO_SERVICE_URL=%s)", PORTFOLIO_SERVICE_URL)
    yield
    if portfolio_client is not None:
        portfolio_client.close()
    engine.dispose()


app = FastAPI(title="Users Service", lifespan=lifespan)


# 6. MIDDLEWARE REQUEST-ID (propaga l'ID anche ai log interni via ContextVar)
@app.middleware("http")
async def add_request_id(request: Request, call_next):
    request_id = request.headers.get("X-Request-ID") or str(uuid.uuid4())
    token = request_id_ctx.set(request_id)
    try:
        logger.info("Ricevuta chiamata %s %s", request.method, request.url.path)
        response = await call_next(request)
        response.headers["X-Request-ID"] = request_id
        return response
    finally:
        request_id_ctx.reset(token)


# 7. ENDPOINT
@app.get("/health")
def health(db: Session = Depends(get_db)):
    db.execute(text("SELECT 1"))
    return {"status": "ok"}


@app.post("/users", response_model=UserOut, status_code=201)
def create_user(user: UserCreate, db: Session = Depends(get_db)):
    normalized_email = user.email.strip().lower()
    new_user = UserDB(email=normalized_email)
    try:
        db.add(new_user)
        db.commit()
        db.refresh(new_user)
        logger.info("Utente creato: id=%s, email=%s", new_user.id, new_user.email)
        return new_user
    except IntegrityError:
        db.rollback()
        logger.warning("Tentativo di registrazione email duplicata: %s", normalized_email)
        raise HTTPException(status_code=409, detail="Email già registrata")


@app.get("/users/{user_id}", response_model=UserOut)
def get_user(user_id: int, db: Session = Depends(get_db)):
    user = db.get(UserDB, user_id)
    if not user:
        raise HTTPException(status_code=404, detail="Utente non trovato")
    return user


@app.delete("/users/{user_id}", response_model=UserDeleteOut, status_code=200)
def delete_user(user_id: int, db: Session = Depends(get_db)):
    user = db.get(UserDB, user_id)
    if not user:
        raise HTTPException(status_code=404, detail="Utente non trovato")

    had_portfolio, refunded_cash = close_user_portfolio(user_id)

    db.delete(user)
    db.commit()
    logger.info(
        "Utente cancellato: id=%s, had_portfolio=%s, refunded_cash=%s USD",
        user_id,
        had_portfolio,
        refunded_cash,
    )
    return UserDeleteOut(
        user_id=user_id,
        had_portfolio=had_portfolio,
        refunded_cash=refunded_cash,
    )
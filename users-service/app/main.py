from contextlib import asynccontextmanager
import uuid

from fastapi import Depends, FastAPI, HTTPException, Request
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.config import PORTFOLIO_SERVICE_URL
from app.logger import logger, request_id_ctx
from app.db import Base, engine, get_db
from app.models import UserDB
from app.portfolio import close_portfolio_client, close_user_portfolio, init_portfolio_client
from app.schemas import UserCreate, UserDeleteOut, UserOut


@asynccontextmanager
async def lifespan(app: FastAPI):
    Base.metadata.create_all(bind=engine)
    init_portfolio_client()
    logger.info("users-service avviato (PORTFOLIO_SERVICE_URL=%s)", PORTFOLIO_SERVICE_URL)
    yield
    close_portfolio_client()
    engine.dispose()


app = FastAPI(title="Users Service", lifespan=lifespan)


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
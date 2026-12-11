from contextlib import asynccontextmanager
from decimal import Decimal
import uuid

from fastapi import Depends, FastAPI, HTTPException, Request
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.config import INITIAL_CASH
from app.logger import logger, request_id_ctx
from app.db import Base, engine, get_db
from app.grpc_server import start_grpc_server, stop_grpc_server
from app.models import PortfolioDB, PositionDB
from app.schemas import PortfolioCloseOut, PortfolioCreate, PortfolioOut
from app.users import close_users_client, init_users_client, verify_user_exists


@asynccontextmanager
async def lifespan(app: FastAPI):
    Base.metadata.create_all(bind=engine)
    init_users_client()
    start_grpc_server()
    yield
    stop_grpc_server()
    close_users_client()
    engine.dispose()


app = FastAPI(title="Portfolio Service", version="1.0.0", lifespan=lifespan)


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
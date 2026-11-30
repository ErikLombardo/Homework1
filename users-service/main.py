import os
import uuid
import logging
from contextlib import asynccontextmanager
from contextvars import ContextVar

from fastapi import Depends, FastAPI, HTTPException, Request, Response
from pydantic import BaseModel, ConfigDict, EmailStr
from sqlalchemy import Column, Integer, String, create_engine, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session, declarative_base, sessionmaker

# 1. TRACCIAMENTO REQUEST-ID E LOGGING
request_id_ctx: ContextVar[str] = ContextVar("request_id", default="-")

class RequestIdFilter(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        record.request_id = request_id_ctx.get()
        return True

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [%(name)s] [req_id=%(request_id)s] %(message)s",
)
logger = logging.getLogger("users-service")
logger.addFilter(RequestIdFilter())

# 2. DATABASE E CONNECTION POOL
DATABASE_URL = os.getenv(
    "DATABASE_URL", "postgresql://user:password@localhost:5433/users_db"
)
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

# 4. CICLO DI VITA DELL'APP (creazione tabelle all'avvio, chiusura pool allo stop)
@asynccontextmanager
async def lifespan(app: FastAPI):
    Base.metadata.create_all(bind=engine)
    yield
    engine.dispose()

app = FastAPI(title="Users Service", lifespan=lifespan)

# 5. MIDDLEWARE REQUEST-ID (propaga l'ID anche ai log interni via ContextVar)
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

# 6. ENDPOINT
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

@app.delete("/users/{user_id}", status_code=204)
def delete_user(user_id: int, db: Session = Depends(get_db)):
    user = db.get(UserDB, user_id)
    if not user:
        raise HTTPException(status_code=404, detail="Utente non trovato")
    db.delete(user)
    db.commit()
    logger.info("Utente cancellato: id=%s", user_id)
    return Response(status_code=204)
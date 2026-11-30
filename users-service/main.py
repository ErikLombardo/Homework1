import os
import uuid
import logging
from fastapi import FastAPI, HTTPException, Request
from pydantic import BaseModel, EmailStr
from sqlalchemy import create_engine, Column, Integer, String
from sqlalchemy.orm import declarative_base, sessionmaker
from sqlalchemy.exc import IntegrityError

# 1. CONFIGURAZIONE DEI LOG (Igiene dei microservizi richiesta dalla traccia)
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("users-service")

# 2. CONNESSIONE AL DATABASE PRIVATO (users-db)
# Legge l'indirizzo del DB dalle variabili d'ambiente di Docker
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://user:password@localhost:5433/users_db")
engine = create_engine(DATABASE_URL)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()

# 3. MODELLO DELLA TABELLA NEL DATABASE
class UserDB(Base):
    __tablename__ = "users"
    id = Column(Integer, primary_key=True, index=True)
    email = Column(String, unique=True, index=True, nullable=False)

# Crea automaticamente la tabella "users" su Postgres all'avvio se non esiste
Base.metadata.create_all(bind=engine)

# Schema dei dati che il client deve inviare per registrarsi
class UserCreate(BaseModel):
    email: str

app = FastAPI(title="Users Service")

# 4. MIDDLEWARE PER IL REQUEST-ID (Tracciamento richieste tra microservizi)
@app.middleware("http")
async def add_request_id(request: Request, call_next):
    request_id = request.headers.get("X-Request-ID", str(uuid.uuid4()))
    logger.info(f"[req_id={request_id}] Ricevuta chiamata {request.method} {request.url.path}")
    response = await call_next(request)
    response.headers["X-Request-ID"] = request_id
    return response

# 5. GLI ENDPOINT REST (Le azioni vere e proprie)

# A) Registra un nuovo utente
@app.post("/users", status_code=201)
def create_user(user: UserCreate):
    db = SessionLocal()
    try:
        new_user = UserDB(email=user.email)
        db.add(new_user)
        db.commit()
        db.refresh(new_user)
        logger.info(f"Utente creato: id={new_user.id}, email={new_user.email}")
        return {"id": new_user.id, "email": new_user.email}
    except IntegrityError:
        db.rollback()
        raise HTTPException(status_code=409, detail="Email già registrata")
    finally:
        db.close()

# B) Controlla se un utente esiste (usato da portfolio e orders)
@app.get("/users/{user_id}")
def get_user(user_id: int):
    db = SessionLocal()
    try:
        user = db.query(UserDB).filter(UserDB.id == user_id).first()
        if not user:
            raise HTTPException(status_code=404, detail="Utente non trovato")
        return {"id": user.id, "email": user.email, "exists": True}
    finally:
        db.close()

# C) Cancella un utente
@app.delete("/users/{user_id}")
def delete_user(user_id: int):
    db = SessionLocal()
    try:
        user = db.query(UserDB).filter(UserDB.id == user_id).first()
        if not user:
            raise HTTPException(status_code=404, detail="Utente non trovato")
        db.delete(user)
        db.commit()
        logger.info(f"Utente cancellato: id={user_id}")
        return {"message": f"Utente {user_id} cancellato con successo"}
    finally:
        db.close()
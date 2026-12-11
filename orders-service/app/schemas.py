from datetime import datetime
from decimal import Decimal
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.config import SYMBOL_REGEX


class OrderCreate(BaseModel):
    user_id: int = Field(..., gt=0)
    symbol: str = Field(..., min_length=1, max_length=15)
    side: Literal["BUY", "SELL"]
    quantity: int = Field(..., gt=0)

    @field_validator("symbol")
    @classmethod
    def normalize_symbol(cls, v: str) -> str:
        cleaned = v.strip().upper()
        if not SYMBOL_REGEX.match(cleaned):
            raise ValueError("Simbolo non valido (usa solo lettere, cifre, punti o trattini).")
        return cleaned


class OrderOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    order_id: str
    user_id: int
    symbol: str
    side: str
    quantity: int
    price: Decimal
    price_date: str | None
    total_amount: Decimal
    status: str
    rejection_code: str | None
    message: str
    created_at: datetime
    updated_at: datetime
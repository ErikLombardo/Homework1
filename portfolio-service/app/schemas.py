from datetime import datetime
from decimal import Decimal

from pydantic import BaseModel, ConfigDict, Field


class PortfolioCreate(BaseModel):
    user_id: int = Field(..., gt=0)


class PositionOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    symbol: str
    quantity: int


class PortfolioOut(BaseModel):
    user_id: int
    cash: Decimal
    currency: str = "USD"
    status: str
    created_at: datetime
    positions: list[PositionOut]


class PortfolioCloseOut(BaseModel):
    user_id: int
    status: str
    refunded_cash: Decimal
    currency: str = "USD"
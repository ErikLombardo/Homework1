from decimal import Decimal

from pydantic import BaseModel, ConfigDict, EmailStr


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
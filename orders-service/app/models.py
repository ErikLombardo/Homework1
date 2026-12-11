from datetime import datetime, timezone

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    Column,
    DateTime,
    Integer,
    Numeric,
    String,
)

from app.db import Base


class OrderDB(Base):
    __tablename__ = "orders"

    order_id = Column(String(64), primary_key=True)
    user_id = Column(BigInteger, nullable=False, index=True)
    symbol = Column(String(15), nullable=False, index=True)
    side = Column(String(10), nullable=False)  # BUY | SELL
    quantity = Column(Integer, nullable=False)
    price = Column(Numeric(18, 6), nullable=False)
    price_date = Column(String(32), nullable=True)
    total_amount = Column(Numeric(18, 6), nullable=False)
    status = Column(String(16), nullable=False, default="PENDING")  # PENDING | EXECUTED | REJECTED
    rejection_code = Column(String(32), nullable=True)
    message = Column(String(255), nullable=False, default="")
    created_at = Column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
    )
    updated_at = Column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
    )

    __table_args__ = (
        CheckConstraint("side IN ('BUY', 'SELL')", name="ck_orders_side_valid"),
        CheckConstraint("quantity > 0", name="ck_orders_quantity_positive"),
        CheckConstraint("price > 0", name="ck_orders_price_positive"),
    )
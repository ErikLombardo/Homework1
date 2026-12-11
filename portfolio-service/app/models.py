from datetime import datetime, timezone

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    Column,
    DateTime,
    ForeignKey,
    Integer,
    Numeric,
    String,
)

from app.db import Base


class PortfolioDB(Base):
    __tablename__ = "portfolios"

    user_id = Column(BigInteger, primary_key=True)
    cash = Column(Numeric(18, 6), nullable=False)
    status = Column(String(16), nullable=False, default="ACTIVE")  # ACTIVE | CLOSED
    created_at = Column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
    )

    __table_args__ = (
        CheckConstraint("cash >= 0", name="ck_portfolios_cash_non_negative"),
        CheckConstraint("status IN ('ACTIVE', 'CLOSED')", name="ck_portfolios_status_valid"),
    )


class PositionDB(Base):
    __tablename__ = "positions"

    user_id = Column(
        BigInteger,
        ForeignKey("portfolios.user_id", ondelete="CASCADE"),
        primary_key=True,
    )
    symbol = Column(String(15), primary_key=True)
    quantity = Column(Integer, nullable=False)

    __table_args__ = (
        CheckConstraint("quantity > 0", name="ck_positions_quantity_positive"),
    )


class AppliedOrderDB(Base):
    __tablename__ = "applied_orders"

    order_id = Column(String(64), primary_key=True)
    user_id = Column(BigInteger, nullable=False, index=True)
    symbol = Column(String(15), nullable=False)
    side = Column(String(10), nullable=False)
    quantity = Column(Integer, nullable=False)
    price = Column(Numeric(18, 6), nullable=False)
    status = Column(String(32), nullable=False)  # APPLIED | INSUFFICIENT_FUNDS | INSUFFICIENT_SHARES | PORTFOLIO_NOT_FOUND
    message = Column(String(255), nullable=False, default="OK")
    processed_at = Column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
    )
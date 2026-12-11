from datetime import datetime, timezone

from sqlalchemy import BigInteger, Column, Date, DateTime, Integer, Numeric, String

from app.db import Base


class WatchlistItem(Base):
    __tablename__ = "watchlist"

    user_id = Column(Integer, primary_key=True)
    symbol = Column(String(15), primary_key=True)
    created_at = Column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
    )


class DailyPrice(Base):
    __tablename__ = "daily_prices"

    symbol = Column(String(15), primary_key=True)
    date = Column(Date, primary_key=True)
    open = Column(Numeric(18, 6), nullable=False)
    high = Column(Numeric(18, 6), nullable=False)
    low = Column(Numeric(18, 6), nullable=False)
    close = Column(Numeric(18, 6), nullable=False)
    volume = Column(BigInteger, nullable=False)
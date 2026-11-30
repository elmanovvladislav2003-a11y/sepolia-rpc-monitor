from datetime import datetime

from sqlalchemy import Index
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    pass


class Metric(Base):
    __tablename__ = "metrics"
    __table_args__ = (Index("ix_metrics_timestamp", "timestamp"),)

    id: Mapped[int] = mapped_column(primary_key=True)
    endpoint_name: Mapped[str]
    timestamp: Mapped[datetime]
    latency_ms: Mapped[float | None]
    success: Mapped[bool]
    block_number: Mapped[int | None]
    chain_id: Mapped[int | None]

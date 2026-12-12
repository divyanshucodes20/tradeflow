from datetime import datetime, timezone
from decimal import Decimal
from typing import Literal
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field


class TradeExecutedData(BaseModel):
    model_config = ConfigDict(extra="forbid")

    order_id: UUID
    account_id: str
    ticker: str
    side: Literal["BUY", "SELL"]
    quantity: int = Field(gt=0)
    execution_price: Decimal = Field(gt=0)


class TradeExecutedEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_id: UUID = Field(default_factory=uuid4)
    event_type: Literal["TradeExecuted"] = "TradeExecuted"
    schema_version: int = 1
    occurred_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc)
    )
    producer: Literal["trade-service"] = "trade-service"
    data: TradeExecutedData

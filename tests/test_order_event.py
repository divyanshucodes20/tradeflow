from uuid import uuid4

import pytest
from pydantic import ValidationError

from services.trade_service.consume_orders import parse_order_created_event
from shared.event_contracts.order_events import (
    OrderCreatedData,
    OrderCreatedEvent,
)


def test_order_created_event():

    order_id = uuid4()

    data = OrderCreatedData(
        order_id=order_id,
        account_id="ACC001",
        ticker="AAPL",
        side="BUY",
        quantity=10,
        limit_price="200.00",
    )

    event = OrderCreatedEvent(data=data)

    assert event.event_type == "OrderCreated"
    assert event.schema_version == 1
    assert event.data.order_id == order_id
    decoded = parse_order_created_event(
        event.model_dump_json().encode("utf-8")
    )
    assert decoded == event

    print(event.model_dump(mode="json"))


def test_consumer_rejects_invalid_order_event():
    with pytest.raises(ValidationError):
        parse_order_created_event(b'{"event_type":"Unknown"}')
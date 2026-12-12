from decimal import Decimal
from uuid import uuid4

from shared.event_contracts.order_events import (
    OrderCreatedData,
    OrderCreatedEvent,
)
from shared.event_contracts.trade_events import (
    TradeExecutedData,
    TradeExecutedEvent,
)
from services.portfolio_service.consume_trades import (
    parse_trade_executed_event,
)
from services.portfolio_service.portfolio_store import PortfolioStore
from services.trade_service.consume_orders import (
    KafkaTradeEventPublisher,
    build_trade_executed_event,
)


def create_order_event(side="BUY", quantity=10):
    order_id = uuid4()
    return OrderCreatedEvent(
        event_id=order_id,
        data=OrderCreatedData(
            order_id=order_id,
            account_id="ACC001",
            ticker="AAPL",
            side=side,
            quantity=quantity,
            limit_price=Decimal("200.00"),
        ),
    )


def test_trade_service_publishes_simulated_fill_at_limit_price():
    order_event = create_order_event()
    trade_event = build_trade_executed_event(order_event)

    assert trade_event.event_id == order_event.event_id
    assert trade_event.data.order_id == order_event.data.order_id
    assert trade_event.data.execution_price == Decimal("200.00")


def test_trade_publisher_serializes_shared_event_contract():
    class FakeMessage:
        @staticmethod
        def topic():
            return "trades.executed"

        @staticmethod
        def partition():
            return 0

        @staticmethod
        def offset():
            return 1

    class FakeProducer:
        def produce(self, **kwargs):
            self.kwargs = kwargs
            kwargs["callback"](None, FakeMessage())

        @staticmethod
        def flush(timeout):
            return 0

    trade_event = build_trade_executed_event(create_order_event())
    producer = FakeProducer()

    KafkaTradeEventPublisher(producer=producer).publish(trade_event)

    assert producer.kwargs["topic"] == "trades.executed"
    assert producer.kwargs["key"] == b"ACC001"
    assert parse_trade_executed_event(producer.kwargs["value"]) == trade_event


def test_portfolio_applies_fills_once_and_keeps_accounts_separate(tmp_path):
    store = PortfolioStore(tmp_path / "portfolio.sqlite3")
    order_event = create_order_event()
    buy_event = build_trade_executed_event(order_event)

    assert store.apply_trade(buy_event) == (10, True)
    assert store.apply_trade(buy_event) == (10, False)

    sell_event = TradeExecutedEvent(
        event_id=uuid4(),
        data=TradeExecutedData(
            order_id=uuid4(),
            account_id="ACC001",
            ticker="AAPL",
            side="SELL",
            quantity=3,
            execution_price=Decimal("205.00"),
        ),
    )
    other_account_event = TradeExecutedEvent(
        event_id=uuid4(),
        data=TradeExecutedData(
            order_id=uuid4(),
            account_id="ACC002",
            ticker="AAPL",
            side="BUY",
            quantity=4,
            execution_price=Decimal("200.00"),
        ),
    )

    assert store.apply_trade(sell_event) == (7, True)
    assert store.apply_trade(other_account_event) == (4, True)
    assert store.get_position("ACC001", "AAPL") == 7
    assert store.get_position("ACC002", "AAPL") == 4

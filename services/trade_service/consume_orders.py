import logging
import os
from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer
from shared.event_contracts.order_events import OrderCreatedEvent
from shared.event_contracts.trade_events import (
    TradeExecutedData,
    TradeExecutedEvent,
)

logger = logging.getLogger("tradeflow.trade_service")

ORDERS_TOPIC = os.environ.get(
    "KAFKA_ORDERS_CREATED_TOPIC",
    "orders.created",
)
TRADES_TOPIC = os.environ.get(
    "KAFKA_TRADE_EXECUTED_TOPIC",
    "trades.executed",
)


def parse_order_created_event(payload: bytes) -> OrderCreatedEvent:
    return OrderCreatedEvent.model_validate_json(payload)


def build_trade_executed_event(
    order_event: OrderCreatedEvent,
) -> TradeExecutedEvent:
    return TradeExecutedEvent(
        event_id=order_event.event_id,
        occurred_at=datetime.now(timezone.utc),
        data=TradeExecutedData(
            order_id=order_event.data.order_id,
            account_id=order_event.data.account_id,
            ticker=order_event.data.ticker,
            side=order_event.data.side,
            quantity=order_event.data.quantity,
            execution_price=order_event.data.limit_price,
        ),
    )


class KafkaTradeEventPublisher:
    def __init__(self, producer=None):
        if producer is None:
            producer = Producer({
                "bootstrap.servers": os.environ.get(
                    "KAFKA_BOOTSTRAP_SERVERS",
                    "localhost:9092",
                ),
                "client.id": "tradeflow-trade-service",
                "enable.idempotence": True,
            })
        self.producer = producer

    def publish(self, event: TradeExecutedEvent) -> None:
        delivery_errors = []

        def delivery_report(err, message):
            if err is not None:
                delivery_errors.append(err)
                logger.error("Trade event delivery failed: %s", err)
            else:
                logger.info(
                    "Published TradeExecuted: topic=%s partition=%s offset=%s",
                    message.topic(),
                    message.partition(),
                    message.offset(),
                )

        try:
            self.producer.produce(
                topic=TRADES_TOPIC,
                key=event.data.account_id.encode("utf-8"),
                value=event.model_dump_json().encode("utf-8"),
                callback=delivery_report,
            )
            remaining = self.producer.flush(timeout=10)
        except (KafkaException, BufferError) as exc:
            raise RuntimeError(f"Could not publish trade event: {exc}") from exc

        if remaining > 0:
            raise TimeoutError("Timed out publishing TradeExecuted event.")
        if delivery_errors:
            raise RuntimeError(
                f"Trade event delivery failed: {delivery_errors[0]}"
            )


def consume_orders():
    consumer = Consumer({
        "bootstrap.servers": os.environ.get(
            "KAFKA_BOOTSTRAP_SERVERS",
            "localhost:9092",
        ),
        "group.id": os.environ.get(
            "KAFKA_CONSUMER_GROUP_ID",
            "trade-service",
        ),
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })

    try:
        publisher = KafkaTradeEventPublisher()
        consumer.subscribe([ORDERS_TOPIC])
        logger.info(
            "Listening on %s and publishing fills to %s",
            ORDERS_TOPIC,
            TRADES_TOPIC,
        )

        while True:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    continue
                logger.error("Kafka consumer error: %s", message.error())
                continue

            order_event = parse_order_created_event(message.value())
            trade_event = build_trade_executed_event(order_event)
            publisher.publish(trade_event)
            logger.info(
                "Simulated fill: order_id=%s account_id=%s ticker=%s "
                "side=%s quantity=%s execution_price=%s",
                trade_event.data.order_id,
                trade_event.data.account_id,
                trade_event.data.ticker,
                trade_event.data.side,
                trade_event.data.quantity,
                trade_event.data.execution_price,
            )
            consumer.commit(message=message, asynchronous=False)
    finally:
        consumer.close()


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    try:
        consume_orders()
    except KeyboardInterrupt:
        logger.info("Trade service stopped")


if __name__ == "__main__":
    main()

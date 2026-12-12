import logging

from confluent_kafka import KafkaException, Producer
from django.conf import settings
from shared.event_contracts.order_events import (
    OrderCreatedData,
    OrderCreatedEvent,
)

logger = logging.getLogger(__name__)


class KafkaPublishError(RuntimeError):
    def __init__(self, order_id: str, message: str):
        super().__init__(message)
        self.order_id = order_id


class KafkaOrderEventPublisher:
    def __init__(self, producer=None):
        if producer is None:
            producer = Producer({
                "bootstrap.servers": settings.KAFKA_BOOTSTRAP_SERVERS,
                "client.id": "tradeflow-order-service",
            })
        self.producer = producer

    def publish_order_created(self, order):
        event = OrderCreatedEvent(
            event_id=order.order_id,
            occurred_at=order.created_at,
            data=OrderCreatedData(
                order_id=order.order_id,
                account_id=order.account_id,
                ticker=order.ticker,
                side=order.side,
                quantity=order.quantity,
                limit_price=order.limit_price,
            ),
        )

        delivery_errors = []

        def delivery_report(err, message):
            if err is not None:
                delivery_errors.append(err)
                logger.error("Kafka delivery failed: %s", err)
            else:
                logger.info(
                    "Event delivered: topic=%s partition=%s offset=%s",
                    message.topic(),
                    message.partition(),
                    message.offset(),
                )

        try:
            self.producer.produce(
                topic=settings.KAFKA_ORDERS_CREATED_TOPIC,
                key=order.account_id.encode("utf-8"),
                value=event.model_dump_json().encode("utf-8"),
                callback=delivery_report,
            )
            remaining = self.producer.flush(timeout=10)
        except (KafkaException, BufferError) as exc:
            raise KafkaPublishError(
                str(order.order_id),
                f"Could not publish order event to Kafka: {exc}",
            ) from exc

        if remaining > 0:
            raise KafkaPublishError(
                str(order.order_id),
                "Kafka delivery timed out before the event was acknowledged.",
            )

        if delivery_errors:
            raise KafkaPublishError(
                str(order.order_id),
                f"Kafka delivery failed: {delivery_errors[0]}",
            )

        return event
from datetime import datetime, timezone
from decimal import Decimal
from unittest.mock import patch
from uuid import UUID

from django.urls import reverse
from rest_framework.test import APITestCase

from .models import Order
from .services.kafka_producer import KafkaOrderEventPublisher, KafkaPublishError
from shared.event_contracts.order_events import OrderCreatedEvent


class OrderCreateApiTests(APITestCase):
    def setUp(self):
        self.url = reverse("order-create")
        self.payload = {
            "account_id": "ACC001",
            "ticker": "aapl",
            "side": "BUY",
            "quantity": 10,
            "limit_price": "200.00",
        }

    @patch("orders.views.kafka_publisher.publish_order_created")
    def test_create_order_persists_and_publishes(self, publish_order_created):
        response = self.client.post(self.url, self.payload, format="json")

        self.assertEqual(response.status_code, 201)
        self.assertEqual(response.data["ticker"], "AAPL")
        order = Order.objects.get(order_id=response.data["order_id"])
        self.assertEqual(order.ticker, "AAPL")
        publish_order_created.assert_called_once_with(order)

    @patch("orders.views.kafka_publisher.publish_order_created")
    def test_invalid_order_is_not_saved_or_published(self, publish_order_created):
        payload = {**self.payload, "quantity": 0}

        response = self.client.post(self.url, payload, format="json")

        self.assertEqual(response.status_code, 400)
        self.assertEqual(Order.objects.count(), 0)
        publish_order_created.assert_not_called()

    @patch("orders.views.kafka_publisher.publish_order_created")
    def test_kafka_failure_is_reported_with_saved_order_id(
        self,
        publish_order_created,
    ):
        def fail_for_order(order):
            raise KafkaPublishError(str(order.order_id), "broker unavailable")

        publish_order_created.side_effect = fail_for_order

        response = self.client.post(self.url, self.payload, format="json")

        self.assertEqual(response.status_code, 503)
        self.assertIn("order_id", response.data)
        self.assertEqual(Order.objects.count(), 1)


class KafkaPublisherTests(APITestCase):
    def test_publisher_sends_contract_json_to_orders_created(self):
        class FakeMessage:
            @staticmethod
            def topic():
                return "orders.created"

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

        order = Order(
            order_id=UUID("a1b17357-3fc7-4e15-80f3-4fdbab506999"),
            account_id="ACC001",
            ticker="AAPL",
            side="BUY",
            quantity=10,
            limit_price=Decimal("200.00"),
            created_at=datetime.now(timezone.utc),
        )
        producer = FakeProducer()
        publisher = KafkaOrderEventPublisher(producer=producer)

        event = publisher.publish_order_created(order)

        self.assertEqual(producer.kwargs["topic"], "orders.created")
        self.assertEqual(producer.kwargs["key"], b"ACC001")
        decoded = OrderCreatedEvent.model_validate_json(
            producer.kwargs["value"]
        )
        self.assertEqual(decoded.event_id, order.order_id)
        self.assertEqual(decoded.data.ticker, "AAPL")
        self.assertEqual(event.data.quantity, 10)

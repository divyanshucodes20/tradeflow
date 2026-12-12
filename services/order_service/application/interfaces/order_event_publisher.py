from typing import Protocol

from orders.models import Order
from shared.event_contracts.order_events import OrderCreatedEvent


class OrderEventPublisher(Protocol):
    def publish_order_created(self, order: Order) -> OrderCreatedEvent:
        ...

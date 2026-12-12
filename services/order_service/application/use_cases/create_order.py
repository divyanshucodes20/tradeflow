from orders.models import Order
from application.interfaces.order_event_publisher import OrderEventPublisher
from application.interfaces.order_repository import OrderRepository


class CreateOrderUseCase:

    def __init__(
        self,
        repository: OrderRepository,
        event_publisher: OrderEventPublisher,
    ):
        self.repository = repository
        self.event_publisher = event_publisher

    def execute(self, order_data: dict) -> Order:
        order = self.repository.create(
            account_id=order_data["account_id"],
            ticker=order_data["ticker"],
            side=order_data["side"],
            quantity=order_data["quantity"],
            limit_price=order_data["limit_price"],
        )
        self.event_publisher.publish_order_created(order)
        return order
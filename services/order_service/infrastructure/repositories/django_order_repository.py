from orders.models import Order
from application.interfaces.order_repository import OrderRepository


class DjangoOrderRepository(OrderRepository):

    def create(self, **data) -> Order:
        return Order.objects.create(**data)

    def get_by_id(self, order_id: str) -> Order | None:
        try:
            return Order.objects.get(order_id=order_id)
        except Order.DoesNotExist:
            return None
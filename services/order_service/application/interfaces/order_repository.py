from abc import ABC, abstractmethod

from orders.models import Order


class OrderRepository(ABC):

    @abstractmethod
    def create(self, **data) -> Order:
        raise NotImplementedError

    @abstractmethod
    def get_by_id(self, order_id: str) -> Order | None:
        raise NotImplementedError
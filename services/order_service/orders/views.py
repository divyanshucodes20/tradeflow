from rest_framework.views import APIView
from rest_framework.response import Response
from rest_framework import status

from .serializers import OrderCreateSerializer
from infrastructure.repositories.django_order_repository import (
    DjangoOrderRepository,
)
from application.use_cases.create_order import CreateOrderUseCase
from .services.kafka_producer import KafkaOrderEventPublisher, KafkaPublishError

kafka_publisher = KafkaOrderEventPublisher()


class OrderCreateAPIView(APIView):

    def post(self, request):
        serializer = OrderCreateSerializer(data=request.data)
        serializer.is_valid(raise_exception=True)

        repository = DjangoOrderRepository()
        use_case = CreateOrderUseCase(repository, kafka_publisher)

        try:
            order = use_case.execute(serializer.validated_data)
        except KafkaPublishError as exc:
            return Response(
                {
                    "detail": "The order was saved, but its event was not delivered.",
                    "order_id": exc.order_id,
                    "error": str(exc),
                },
                status=status.HTTP_503_SERVICE_UNAVAILABLE,
            )

        return Response(
            {
                "order_id": str(order.order_id),
                "account_id": order.account_id,
                "ticker": order.ticker,
                "side": order.side,
                "quantity": order.quantity,
                "limit_price": str(order.limit_price),
                "status": order.status,
                "created_at": order.created_at,
            },
            status=status.HTTP_201_CREATED,
        )
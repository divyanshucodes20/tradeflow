
from decimal import Decimal

from rest_framework import serializers


class OrderCreateSerializer(serializers.Serializer):

    account_id = serializers.CharField(
        max_length=50,
        trim_whitespace=True
    )

    ticker = serializers.RegexField(
        regex=r"^[A-Za-z][A-Za-z0-9.-]{0,19}$"
    )

    side = serializers.ChoiceField(
        choices=["BUY", "SELL"]
    )

    quantity = serializers.IntegerField(
        min_value=1
    )

    limit_price = serializers.DecimalField(
        max_digits=12,
        decimal_places=2,
        min_value=Decimal("0.01")
    )

    def validate_account_id(self, value):
        if not value:
            raise serializers.ValidationError(
                "Account ID cannot be empty."
            )
        return value

    def validate_ticker(self, value):
        return value.upper()

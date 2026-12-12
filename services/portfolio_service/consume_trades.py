import logging
import os
from pathlib import Path

from confluent_kafka import Consumer, KafkaError
from shared.event_contracts.trade_events import TradeExecutedEvent

from services.portfolio_service.portfolio_store import PortfolioStore

logger = logging.getLogger("tradeflow.portfolio_service")


def parse_trade_executed_event(payload: bytes) -> TradeExecutedEvent:
    return TradeExecutedEvent.model_validate_json(payload)


def consume_trades():
    database_path = os.environ.get(
        "PORTFOLIO_DB_PATH",
        str(Path(__file__).with_name("portfolio.sqlite3")),
    )
    store = PortfolioStore(database_path)

    consumer = Consumer({
        "bootstrap.servers": os.environ.get(
            "KAFKA_BOOTSTRAP_SERVERS",
            "localhost:9092",
        ),
        "group.id": os.environ.get(
            "KAFKA_PORTFOLIO_CONSUMER_GROUP_ID",
            "portfolio-service",
        ),
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    topic = os.environ.get(
        "KAFKA_TRADE_EXECUTED_TOPIC",
        "trades.executed",
    )

    try:
        consumer.subscribe([topic])
        logger.info("Listening for trade events on %s", topic)

        while True:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    continue
                logger.error("Kafka consumer error: %s", message.error())
                continue

            event = parse_trade_executed_event(message.value())
            quantity, applied = store.apply_trade(event)
            if applied:
                logger.info(
                    "Portfolio updated: account_id=%s ticker=%s quantity=%s",
                    event.data.account_id,
                    event.data.ticker,
                    quantity,
                )
            else:
                logger.info(
                    "Duplicate trade ignored: event_id=%s",
                    event.event_id,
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
        consume_trades()
    except KeyboardInterrupt:
        logger.info("Portfolio service stopped")


if __name__ == "__main__":
    main()

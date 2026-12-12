# TradeFlow

TradeFlow is a small, runnable order-to-Kafka demo. It now includes order
creation, simulated trade execution, and portfolio position updates. It is not
a production trading platform.

## Architecture

```text
HTTP client
    |
    v
Order API (Django REST Framework)
    | validates the request
    v
CreateOrderUseCase
    | saves through OrderRepository
    v
SQLite (development order store)
    |
    | publishes OrderCreated
    v
Kafka topic: orders.created
    |
    v
Trade Service
    | simulates a fill at the order's limit price
    | publishes TradeExecuted
    v
Kafka topic: trades.executed
    |
    v
Portfolio Service
    | validates fill and applies it once
    +--> SQLite positions keyed by account and ticker
```

### Code responsibilities

- `services/order_service/orders/` contains the Django `Order` model, API
  serializer/view/routes, and Kafka publisher.
- `services/order_service/application/` contains the order use case and
  repository/publisher interfaces. The use case depends on those interfaces,
  not Kafka or Django's ORM implementation.
- `services/order_service/infrastructure/repositories/` implements order
  persistence using Django ORM.
- `shared/event_contracts/order_events.py` and
  `shared/event_contracts/trade_events.py` define the versioned events shared
  across services.
- `services/trade_service/consume_orders.py` consumes `orders.created`, treats
  each order as immediately filled at its submitted limit price, publishes a
  `TradeExecuted` event, then commits the input offset.
- `services/portfolio_service/consume_trades.py` consumes `trades.executed`,
  while `portfolio_store.py` updates persistent SQLite share quantities. It
  records processed event IDs in the same transaction so a Kafka redelivery
  cannot apply a fill twice.
- `docker-compose.yml` runs a single-node Kafka broker for local development.

When a valid order is posted, the API normalizes the ticker, stores the order,
then publishes a JSON event keyed by account ID. Trade Service uses the limit
price as its simulated execution price. Portfolio Service adds BUY quantities
and subtracts SELL quantities; a negative position represents a short position
in this demo. Each service has a separate Kafka consumer group, so each gets
its own copy of the events it subscribes to.

The notification and analytics services are still placeholders. This demo
uses SQLite and does not include authentication, an outbox/retry worker,
market-price feeds, or production Kafka security.

## Run locally (Windows PowerShell)

Run commands from the repository root. Start Docker Desktop first.

1. Start Kafka:

   ```powershell
   docker compose up -d kafka
   docker compose ps
   ```

2. Create both topics (if Kafka is still starting, retry these commands after
   a few seconds):

   ```powershell
   docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic orders.created --partitions 1 --replication-factor 1
   docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic trades.executed --partitions 1 --replication-factor 1
   ```

3. In a separate terminal, start Trade Service:

   ```powershell
   .\venv\Scripts\python.exe -m services.trade_service.consume_orders
   ```

4. In another terminal, start Portfolio Service:

   ```powershell
   .\venv\Scripts\python.exe -m services.portfolio_service.consume_trades
   ```

5. In another terminal, apply database migrations and start the API:

   ```powershell
   .\venv\Scripts\python.exe .\services\order_service\manage.py migrate
   .\venv\Scripts\python.exe .\services\order_service\manage.py runserver 8000
   ```

6. Submit an order from another terminal:

   ```powershell
   $body = @{
       account_id = "ACC001"
       ticker = "aapl"
       side = "BUY"
       quantity = 10
       limit_price = "200.00"
   } | ConvertTo-Json

   Invoke-RestMethod -Method Post `
       -Uri http://127.0.0.1:8000/api/orders/ `
       -ContentType "application/json" `
       -Body $body
   ```

The API should return `201 Created` with an order ID and normalized ticker
`AAPL`. Trade Service should log its simulated fill. Portfolio Service should
log the updated position, for example `account_id=ACC001 ticker=AAPL quantity=10`.

To inspect simulated fills directly, open another terminal and run:

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic trades.executed --from-beginning
```

Portfolio quantities persist in
`services/portfolio_service/portfolio.sqlite3`. Stop the API and both services
with Ctrl+C. Stop Kafka while preserving its data with:

```powershell
docker compose down
```

To inspect stored positions after processing orders:

```powershell
.\venv\Scripts\python.exe -c "import sqlite3; db=sqlite3.connect(r'services\portfolio_service\portfolio.sqlite3'); print(db.execute('SELECT account_id, ticker, quantity FROM positions ORDER BY account_id, ticker').fetchall()); db.close()"
```

### Configuration

Defaults are `localhost:9092`, `orders.created`, and `trades.executed`.
Override them in PowerShell before starting the services if needed:

```powershell
$env:KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
$env:KAFKA_ORDERS_CREATED_TOPIC = "orders.created"
$env:KAFKA_TRADE_EXECUTED_TOPIC = "trades.executed"
$env:KAFKA_CONSUMER_GROUP_ID = "trade-service"
$env:KAFKA_PORTFOLIO_CONSUMER_GROUP_ID = "portfolio-service"
$env:PORTFOLIO_DB_PATH = ".\services\portfolio_service\portfolio.sqlite3"
```

If publishing fails, the API returns `503` and includes the saved order ID.
Because this learning demo publishes synchronously without a transactional
outbox, the order remains in SQLite and the event must be recovered manually.

## Tests

Run the event-contract, simulated-trade, and portfolio persistence tests:

```powershell
.\venv\Scripts\python.exe -m pytest -q
```

Run the Django API and publisher tests (these use a fake publisher and do not
need Kafka running):

```powershell
.\venv\Scripts\python.exe .\services\order_service\manage.py test orders
```

Check Django configuration:

```powershell
.\venv\Scripts\python.exe .\services\order_service\manage.py check
```

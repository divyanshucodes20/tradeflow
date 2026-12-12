import sqlite3
from contextlib import closing
from pathlib import Path

from shared.event_contracts.trade_events import TradeExecutedEvent


class PortfolioStore:
    def __init__(self, database_path: str | Path):
        self.database_path = Path(database_path)
        self.database_path.parent.mkdir(parents=True, exist_ok=True)
        self._initialize()

    def _connect(self) -> sqlite3.Connection:
        return sqlite3.connect(self.database_path, timeout=30)

    def _initialize(self):
        with closing(self._connect()) as connection:
            connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS positions (
                    account_id TEXT NOT NULL,
                    ticker TEXT NOT NULL,
                    quantity INTEGER NOT NULL,
                    PRIMARY KEY (account_id, ticker)
                );
                CREATE TABLE IF NOT EXISTS processed_trade_events (
                    event_id TEXT PRIMARY KEY
                );
                """
            )

    def apply_trade(self, event: TradeExecutedEvent) -> tuple[int, bool]:
        quantity_delta = (
            event.data.quantity
            if event.data.side == "BUY"
            else -event.data.quantity
        )

        with closing(self._connect()) as connection:
            with connection:
                cursor = connection.execute(
                    "INSERT OR IGNORE INTO processed_trade_events (event_id) "
                    "VALUES (?)",
                    (str(event.event_id),),
                )
                if cursor.rowcount == 0:
                    row = connection.execute(
                        "SELECT quantity FROM positions "
                        "WHERE account_id = ? AND ticker = ?",
                        (event.data.account_id, event.data.ticker),
                    ).fetchone()
                    return (int(row[0]) if row else 0, False)

                connection.execute(
                    """
                    INSERT INTO positions (account_id, ticker, quantity)
                    VALUES (?, ?, ?)
                    ON CONFLICT (account_id, ticker)
                    DO UPDATE SET quantity = quantity + excluded.quantity
                    """,
                    (
                        event.data.account_id,
                        event.data.ticker,
                        quantity_delta,
                    ),
                )
                row = connection.execute(
                    "SELECT quantity FROM positions "
                    "WHERE account_id = ? AND ticker = ?",
                    (event.data.account_id, event.data.ticker),
                ).fetchone()
                if row is None:
                    raise RuntimeError("Portfolio position was not persisted.")
                return int(row[0]), True

    def get_position(self, account_id: str, ticker: str) -> int:
        with closing(self._connect()) as connection:
            row = connection.execute(
                "SELECT quantity FROM positions "
                "WHERE account_id = ? AND ticker = ?",
                (account_id, ticker),
            ).fetchone()
        return int(row[0]) if row else 0

"""Durable submission fence shared by processes using the same account."""

import json
import os
import sqlite3
import time
from contextlib import closing
from dataclasses import asdict
from decimal import Decimal
from pathlib import Path

from .accounting import SPLITS, normalize, replay, today
from .ownership import AllocationFill, OrderOwner, verify_identity

__all__ = ["STATE", "Journal", "backup_database", "verify_identity"]

_PROJECT = Path(__file__).resolve().parents[2]
_DEFAULT_STATE = (
    _PROJECT / "state"
    if (_PROJECT / "pyproject.toml").exists()
    else Path.home() / ".local/state/nautilus-alpaca"
)
STATE = Path(os.environ.get("ALPACA_STATE_DIR", _DEFAULT_STATE)).resolve()


def backup_database(path: Path, destination: Path) -> None:
    with destination.open("xb"):
        pass
    with (
        closing(
            sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)
        ) as source,
        closing(sqlite3.connect(destination)) as target,
    ):
        source.backup(target)
        if target.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
            raise RuntimeError("Backup verification failed")


class Journal:
    def __init__(self, mode, account, directory=STATE):
        if not account or mode not in ("paper", "live"):
            raise ValueError("Missing journal identity")
        directory.mkdir(parents=True, exist_ok=True)
        self.path = directory / "orders.sqlite3"
        self.stop = directory / "STOP"
        self.scope = f"{mode}:{account}"
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("""CREATE TABLE IF NOT EXISTS orders(
                scope TEXT, cid TEXT, body TEXT NOT NULL, terminal TEXT,
                PRIMARY KEY(scope, cid))""")

            if db.execute("PRAGMA user_version").fetchone()[0] > 7:
                raise RuntimeError("Journal schema too new")
            db.execute("""CREATE TABLE IF NOT EXISTS events(
                scope TEXT, cid TEXT, recorded_ns INTEGER, detail TEXT, UNIQUE(scope,cid,detail))""")
            db.execute("""CREATE TABLE IF NOT EXISTS bindings(scope TEXT,cid TEXT,alias TEXT,
            PRIMARY KEY(scope,cid), UNIQUE(scope,alias))""")
            db.execute("""CREATE TABLE IF NOT EXISTS activities(
                scope TEXT, id TEXT, detail TEXT NOT NULL, PRIMARY KEY(scope,id))""")
            db.execute("""CREATE TABLE IF NOT EXISTS owners(
                scope TEXT, cid TEXT, context TEXT NOT NULL, PRIMARY KEY(scope,cid))""")
            db.execute("""CREATE TABLE IF NOT EXISTS executions(
                scope TEXT, tid TEXT, cid TEXT NOT NULL, venue TEXT NOT NULL,
                symbol TEXT NOT NULL, shares INTEGER NOT NULL, price TEXT NOT NULL,
                timestamp_ns INTEGER NOT NULL, PRIMARY KEY(scope,tid))""")
            db.execute(
                "CREATE INDEX IF NOT EXISTS executions_order ON executions(scope,cid)"
            )
            db.execute("""CREATE TABLE IF NOT EXISTS venues(
                scope TEXT, cid TEXT, venue TEXT NOT NULL,
                PRIMARY KEY(scope,cid), UNIQUE(scope,venue))""")
            if db.execute("PRAGMA user_version").fetchone()[0] < 5:
                db.execute("""INSERT INTO venues
                    SELECT DISTINCT scope,cid,venue FROM executions JOIN owners USING(scope,cid)""")
            db.execute("""CREATE TABLE IF NOT EXISTS checkpoints(
                scope TEXT,trader TEXT,strategy TEXT,revision INTEGER,value TEXT,
                PRIMARY KEY(scope,trader,strategy))""")
            db.execute("""CREATE TABLE IF NOT EXISTS corporate_events(
                scope TEXT,id TEXT,detail TEXT NOT NULL,PRIMARY KEY(scope,id))""")
            db.execute("""CREATE TABLE IF NOT EXISTS linked_orders(
                scope TEXT,cid TEXT,parent TEXT,ordinal INTEGER,
                PRIMARY KEY(scope,cid), UNIQUE(scope,parent,ordinal))""")
            db.execute("PRAGMA user_version=7")

    def load_checkpoint(self, trader: str, strategy: str) -> tuple[int, str | None]:
        with closing(sqlite3.connect(self.path)) as db:
            return db.execute(
                "SELECT revision,value FROM checkpoints WHERE scope=? AND trader=? AND strategy=?",
                (self.scope, trader, strategy),
            ).fetchone() or (0, None)

    def save_checkpoint(
        self, trader: str, strategy: str, revision: int, value: str
    ) -> None:
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            key = (self.scope, trader, strategy)
            current = db.execute(
                "SELECT revision FROM checkpoints WHERE scope=? AND trader=? AND strategy=?",
                key,
            ).fetchone()
            if (current or (0,))[0] != revision:
                raise RuntimeError("Stale strategy checkpoint")
            db.execute(
                "INSERT OR REPLACE INTO checkpoints VALUES(?,?,?,?,?)",
                (*key, revision + 1, value),
            )

    def _performance(self, db, day):
        events = [
            json.loads(r[0])
            for r in db.execute(
                "SELECT detail FROM corporate_events WHERE scope=?", (self.scope,)
            )
        ]
        fills = db.execute(
            """SELECT json_extract(context,'$.trader_id'),json_extract(context,'$.strategy_id'),
            json_extract(context,'$.position_id'),symbol,shares,price,timestamp_ns
            FROM executions JOIN owners USING(scope,cid) WHERE scope=?
            ORDER BY timestamp_ns,executions.rowid""",
            (self.scope,),
        )
        return replay(fills, events, day)

    def performance(self, day=None):
        with closing(sqlite3.connect(self.path)) as db:
            db.execute("BEGIN")
            return self._performance(db, day or today())

    def import_actions(self, events, positions, day=None):
        """Persist due adjustments once, checking changed share counts against Alpaca."""
        day = day or today()
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            owned = {
                row[0]
                for row in db.execute(
                    "SELECT DISTINCT symbol FROM executions JOIN owners USING(scope,cid) WHERE scope=?",
                    (self.scope,),
                )
            }
            splits = set()
            for raw in events:
                if raw["symbol"] not in owned or raw["ex_date"] > day.isoformat():
                    continue
                event = normalize(raw)
                encoded = json.dumps(event, sort_keys=True)
                key = (self.scope, event["id"])
                prior = db.execute(
                    "SELECT detail FROM corporate_events WHERE scope=? AND id=?", key
                ).fetchone()
                if prior:
                    if prior[0] != encoded:
                        raise ValueError("Conflicting corporate action")
                    continue
                db.execute(
                    "INSERT INTO corporate_events VALUES(?,?,?)", (*key, encoded)
                )
                if event["kind"] in SPLITS:
                    splits.add(event["symbol"])
            if splits:
                rows = self._performance(db, day)
                broker = {p["symbol"]: Decimal(p["qty"]) for p in positions}
                for symbol in splits:
                    total = sum(r["shares"] for r in rows if r["symbol"] == symbol)
                    if total != broker.get(symbol, 0):
                        raise ValueError("Split differs from broker position")

    def venues(self) -> dict[str, str]:
        with closing(sqlite3.connect(self.path)) as db:
            return dict(
                db.execute(
                    "SELECT cid,venue FROM venues JOIN owners USING(scope,cid) WHERE scope=?",
                    (self.scope,),
                )
            )

    def pin(self, cid: str, venue: str) -> None:
        """Only a verified replacement may change a broker order ID."""
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute(
                "INSERT INTO venues VALUES (?,?,?) ON CONFLICT(scope,cid) DO NOTHING",
                (self.scope, cid, venue),
            )
            if db.execute(
                "SELECT venue FROM venues WHERE scope=? AND cid=?", (self.scope, cid)
            ).fetchone() != (venue,):
                raise RuntimeError("Broker order identity changed")

    def owner(self, cid: str) -> OrderOwner | None:
        with closing(sqlite3.connect(self.path)) as db:
            row = db.execute(
                "SELECT context FROM owners WHERE scope=? AND cid=?", (self.scope, cid)
            ).fetchone()
        if not row:
            return None
        data = json.loads(row[0])
        data["tags"] = tuple(data["tags"])
        return OrderOwner(**data)

    def apply_fills(self, cid: str, fills: list[AllocationFill]):
        """Atomically deduplicate stream and REST executions across process restarts."""
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute(
                "SELECT body FROM orders WHERE scope=? AND cid=?", (self.scope, cid)
            ).fetchone()
            if not row:
                raise ValueError("Execution without reservation")
            body = json.loads(row[0])
            for fill in fills:
                if (body["symbol"], body["side"]) != (fill.symbol, fill.side):
                    raise ValueError("Execution identity conflict")
                shares = int(fill.quantity) * (1 if fill.side == "buy" else -1)
                detail = (
                    cid,
                    fill.venue_order_id,
                    fill.symbol,
                    shares,
                    str(fill.price.normalize()),
                )
                key = (self.scope, fill.trade_id)
                db.execute(
                    "INSERT OR IGNORE INTO executions VALUES(?,?,?,?,?,?,?,?)",
                    (*key, *detail, fill.timestamp_ns),
                )
                if (
                    db.execute(
                        "SELECT cid,venue,symbol,shares,price FROM executions WHERE scope=? AND tid=?",
                        key,
                    ).fetchone()
                    != detail
                ):
                    raise ValueError("Conflicting trade ID")
            total = db.execute(
                "SELECT COALESCE(SUM(ABS(shares)),0) FROM executions WHERE scope=? AND cid=?",
                (self.scope, cid),
            ).fetchone()[0]
            if total > Decimal(body["qty"]):
                raise ValueError("Allocation exceeds submitted quantity")

    def filled_quantity(self, cid: str) -> int:
        with closing(sqlite3.connect(self.path)) as db:
            return db.execute(
                "SELECT COALESCE(SUM(ABS(shares)),0) FROM executions WHERE scope=? AND cid=?",
                (self.scope, cid),
            ).fetchone()[0]

    def allocations(self):
        with closing(sqlite3.connect(self.path)) as db:
            db.execute("BEGIN")
            if db.execute(
                "SELECT 1 FROM corporate_events WHERE scope=? LIMIT 1", (self.scope,)
            ).fetchone():
                return [
                    {
                        k: row[k]
                        for k in (
                            "trader_id",
                            "strategy_id",
                            "position_id",
                            "symbol",
                            "shares",
                        )
                    }
                    for row in self._performance(db, today())
                    if row["shares"]
                ]
            rows = db.execute(
                """SELECT json_extract(context,'$.trader_id'),json_extract(context,'$.strategy_id'),
                json_extract(context,'$.position_id'),symbol,SUM(shares)
                FROM executions JOIN owners USING(scope,cid) WHERE scope=?
                GROUP BY 1,2,3,4 HAVING SUM(shares)<>0 ORDER BY 1,2,3,4""",
                (self.scope,),
            )
            return [
                {
                    "trader_id": t,
                    "strategy_id": s,
                    "position_id": p,
                    "symbol": sym,
                    "shares": n,
                }
                for t, s, p, sym, n in rows
            ]

    def sale_snapshot(self, orders):
        return self.allocations(), {
            row["client_order_id"]: self.owner(row["client_order_id"])
            for row in orders
            if row["side"] == "sell"
        }

    def statement_entry(self, row):
        detail = json.dumps(row, sort_keys=True)
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute(
                "INSERT OR IGNORE INTO activities VALUES(?,?,?)",
                (self.scope, row["id"], detail),
            )
            if (
                db.execute(
                    "SELECT detail FROM activities WHERE scope=? AND id=?",
                    (self.scope, row["id"]),
                ).fetchone()[0]
                != detail
            ):
                raise ValueError("Conflicting broker activity")

    def claim(self):
        """Hold a single execution writer per account for this process lifetime."""
        import fcntl
        from hashlib import sha256

        path = self.path.parent / (sha256(self.scope.encode()).hexdigest() + ".lock")
        handle = path.open("a")
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            handle.close()
            raise RuntimeError("Another execution node owns this account") from exc
        return handle

    def bindings(self):
        with closing(sqlite3.connect(self.path)) as db:
            return dict(
                db.execute(
                    "SELECT cid,alias FROM bindings WHERE scope=?", (self.scope,)
                )
            )

    def replacement(self, cid: str, venue: str, alias: str) -> dict | None:
        with closing(sqlite3.connect(self.path)) as db:
            row = db.execute(
                """SELECT detail FROM events WHERE scope=? AND cid=?
                AND json_extract(detail,'$.venue')=?
                AND json_extract(detail,'$.replace.client_order_id')=?""",
                (self.scope, cid, venue, alias),
            ).fetchone()
        return json.loads(row[0])["replace"] if row else None

    def bind(self, cid, alias, body, venue=None):
        with closing(sqlite3.connect(self.path)) as db, db:
            if (
                db.execute(
                    "UPDATE orders SET body=? WHERE scope=? AND cid=? AND terminal IS NULL",
                    (json.dumps(body), self.scope, cid),
                ).rowcount
                != 1
            ):
                raise RuntimeError("Cannot bind inactive order")
            if venue is not None:
                db.execute(
                    "INSERT INTO venues VALUES (?,?,?) ON CONFLICT(scope,cid) DO UPDATE SET venue=excluded.venue",
                    (self.scope, cid, venue),
                )
            db.execute(
                "INSERT INTO bindings VALUES(?,?,?) ON CONFLICT(scope,cid) DO UPDATE SET alias=excluded.alias",
                (self.scope, cid, alias),
            )

    def linked_groups(self) -> list[list[dict]]:
        groups: dict[str, list[dict]] = {}
        with closing(sqlite3.connect(self.path)) as db:
            for parent, body in db.execute(
                """
                SELECT parent, body FROM linked_orders JOIN orders USING(scope,cid)
                WHERE scope=? AND parent IN (
                    SELECT parent FROM linked_orders JOIN orders USING(scope,cid)
                    WHERE scope=? AND terminal IS NULL)
                ORDER BY parent,ordinal""",
                (self.scope, self.scope),
            ):
                groups.setdefault(parent, []).append(json.loads(body))
        return list(groups.values())

    def reserve_many(self, rows, owners=None, linked=False):
        try:
            with closing(sqlite3.connect(self.path)) as db, db:
                db.executemany(
                    "INSERT INTO orders VALUES(?,?,?,NULL)",
                    [(self.scope, r["client_order_id"], json.dumps(r)) for r in rows],
                )
                if linked:
                    db.executemany(
                        "INSERT INTO linked_orders VALUES(?,?,?,?)",
                        [
                            (
                                self.scope,
                                row["client_order_id"],
                                rows[0]["client_order_id"],
                                i,
                            )
                            for i, row in enumerate(rows)
                        ],
                    )
                if owners is not None:
                    db.executemany(
                        "INSERT INTO owners VALUES(?,?,?)",
                        [
                            (
                                self.scope,
                                row["client_order_id"],
                                json.dumps(asdict(owner), allow_nan=False),
                            )
                            for row, owner in zip(rows, owners, strict=True)
                        ],
                    )
            return True
        except sqlite3.IntegrityError:
            return False

    def record(self, cid, event):
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute(
                "INSERT OR IGNORE INTO events VALUES (?,?,?,?)",
                (
                    self.scope,
                    cid,
                    time.time_ns(),
                    json.dumps(event, sort_keys=True, default=str),
                ),
            )

    def backup(self, destination):
        backup_database(self.path, destination)

    def reserve(self, body, owner: OrderOwner | None = None):
        return self.reserve_many([body], [owner] if owner is not None else None)

    def pending(self):
        with closing(sqlite3.connect(self.path)) as db:
            return {
                cid: json.loads(body)
                for cid, body in db.execute(
                    "SELECT cid,body FROM orders WHERE scope=? AND terminal IS NULL",
                    (self.scope,),
                )
            }

    def finish(self, cid, status):
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute(
                "UPDATE orders SET terminal=? WHERE scope=? AND cid=? AND terminal IS NULL",
                (status, self.scope, cid),
            )

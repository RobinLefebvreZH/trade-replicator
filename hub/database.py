import json
import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime, date
from pathlib import Path
from typing import Any, Dict, Generator, List, Optional

DB_PATH = Path(str(__import__("os").getenv("DB_PATH", "data/hub.db")))
_local = threading.local()


def _connect() -> sqlite3.Connection:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(DB_PATH), detect_types=sqlite3.PARSE_DECLTYPES)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


@contextmanager
def get_db() -> Generator[sqlite3.Connection, None, None]:
    if not hasattr(_local, "conn") or _local.conn is None:
        _local.conn = _connect()
    conn = _local.conn
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise


def init_db():
    with get_db() as conn:
        conn.executescript("""
            -- event_id is generated once by the Watcher when an event is
            -- first queued, and reused on every retry of that same event.
            -- The UNIQUE index below is what makes replay safe.
            CREATE TABLE IF NOT EXISTS signals (
                id           INTEGER PRIMARY KEY AUTOINCREMENT,
                event_id     TEXT,
                received_at  TEXT DEFAULT (datetime('now')),
                event_type   TEXT NOT NULL,
                symbol       TEXT NOT NULL,
                direction    TEXT,
                volume       REAL,
                entry_price  REAL,
                sl           REAL,
                tp           REAL,
                order_type   TEXT DEFAULT 'MARKET',
                ticket_id    TEXT NOT NULL,
                position_id  TEXT,
                close_volume REAL,
                close_price  REAL,
                timestamp    TEXT NOT NULL,
                raw_payload  TEXT NOT NULL,
                processed    INTEGER DEFAULT 0
            );

            CREATE TABLE IF NOT EXISTS commands (
                id             INTEGER PRIMARY KEY AUTOINCREMENT,
                signal_id      INTEGER REFERENCES signals(id),
                account_id     TEXT NOT NULL,
                platform       TEXT NOT NULL,
                command_type   TEXT NOT NULL,
                payload        TEXT NOT NULL,
                status         TEXT DEFAULT 'PENDING',
                created_at     TEXT DEFAULT (datetime('now')),
                dispatched_at  TEXT,
                completed_at   TEXT,
                clone_ticket   TEXT,
                result         TEXT,
                retry_count    INTEGER DEFAULT 0,
                fallback_sized INTEGER DEFAULT 0
            );

            -- Dashboard toggles live here, not just in memory. Without this
            -- every runtime change silently reverted to accounts.yaml on the
            -- next restart -- including an account you had turned OFF.
            CREATE TABLE IF NOT EXISTS account_overrides (
                account_id TEXT PRIMARY KEY,
                payload    TEXT NOT NULL,
                updated_at TEXT DEFAULT (datetime('now'))
            );

            CREATE TABLE IF NOT EXISTS account_state (
                account_id      TEXT PRIMARY KEY,
                balance         REAL,
                equity          REAL,
                last_seen       TEXT,
                circuit_broken  INTEGER DEFAULT 0,
                broken_reason   TEXT
            );

            -- volume      = the CLONE's own filled size, reported by the
            --               Executor. 0 until the fill is confirmed.
            -- main_volume = the MASTER's size for this position, used to
            --               compute partial-close ratios.
            -- These are different numbers and must not share a column.
            CREATE TABLE IF NOT EXISTS clone_positions (
                id           INTEGER PRIMARY KEY AUTOINCREMENT,
                account_id   TEXT NOT NULL,
                clone_ticket TEXT,
                main_ticket  TEXT NOT NULL,
                symbol       TEXT NOT NULL,
                direction    TEXT NOT NULL,
                volume       REAL NOT NULL DEFAULT 0,
                main_volume  REAL,
                entry_price  REAL,
                sl           REAL,
                tp           REAL,
                opened_at    TEXT DEFAULT (datetime('now')),
                closed_at    TEXT,
                status       TEXT DEFAULT 'OPEN',
                UNIQUE(account_id, main_ticket)
            );

            -- One equity sample per account per minute: enough for an equity
            -- curve without storing every 1 s Executor check-in.
            CREATE TABLE IF NOT EXISTS equity_points (
                id         INTEGER PRIMARY KEY AUTOINCREMENT,
                account_id TEXT NOT NULL,
                ts         TEXT DEFAULT (datetime('now')),
                balance    REAL,
                equity     REAL
            );

            CREATE INDEX IF NOT EXISTS idx_equity_account_ts
                ON equity_points(account_id, ts);

            CREATE TABLE IF NOT EXISTS daily_pnl (
                id                INTEGER PRIMARY KEY AUTOINCREMENT,
                account_id        TEXT NOT NULL,
                date              TEXT NOT NULL,
                starting_balance  REAL,
                current_pnl_pct   REAL DEFAULT 0.0,
                circuit_broken    INTEGER DEFAULT 0,
                UNIQUE(account_id, date)
            );

            CREATE TABLE IF NOT EXISTS news_tp_backup (
                id           INTEGER PRIMARY KEY AUTOINCREMENT,
                account_id   TEXT NOT NULL,
                main_ticket  TEXT NOT NULL,
                clone_ticket TEXT,
                symbol       TEXT NOT NULL,
                original_tp  REAL NOT NULL,
                original_sl  REAL,
                event_name   TEXT,
                backed_up_at TEXT DEFAULT (datetime('now')),
                restored_at  TEXT,
                status       TEXT DEFAULT 'ACTIVE'
            );

            CREATE INDEX IF NOT EXISTS idx_news_tp_status
                ON news_tp_backup(status);
            CREATE INDEX IF NOT EXISTS idx_commands_account_status
                ON commands(account_id, status);
            CREATE INDEX IF NOT EXISTS idx_commands_signal
                ON commands(signal_id);
            CREATE INDEX IF NOT EXISTS idx_signals_ticket
                ON signals(ticket_id);

            -- fetch_failed_commands() filters on status alone, which cannot
            -- use idx_commands_account_status (leading column account_id),
            -- so it was full-scanning a table that grows forever.
            CREATE INDEX IF NOT EXISTS idx_commands_status_retry
                ON commands(status, retry_count);

            -- Partial index: rows without an event_id (older Watcher builds)
            -- are exempt rather than all colliding on NULL.
            CREATE UNIQUE INDEX IF NOT EXISTS idx_signals_event_id
                ON signals(event_id) WHERE event_id IS NOT NULL;
        """)
    _migrate()


def _migrate():
    """Add columns introduced after a database was first created.

    CREATE TABLE IF NOT EXISTS silently skips existing tables, so new
    columns never appear on databases created by an earlier version.
    """
    with get_db() as conn:
        cols = {
            r["name"]
            for r in conn.execute("PRAGMA table_info(clone_positions)").fetchall()
        }
        st_cols = {
            r["name"] for r in conn.execute("PRAGMA table_info(account_state)").fetchall()
        }
        if "currency" not in st_cols:
            conn.execute("ALTER TABLE account_state ADD COLUMN currency TEXT")

        if "main_volume" not in cols:
            conn.execute("ALTER TABLE clone_positions ADD COLUMN main_volume REAL")

        sig_cols = {
            r["name"] for r in conn.execute("PRAGMA table_info(signals)").fetchall()
        }
        if "event_id" not in sig_cols:
            conn.execute("ALTER TABLE signals ADD COLUMN event_id TEXT")
            conn.execute(
                """CREATE UNIQUE INDEX IF NOT EXISTS idx_signals_event_id
                   ON signals(event_id) WHERE event_id IS NOT NULL"""
            )


# ---------------------------------------------------------------------------
# Signal helpers
# ---------------------------------------------------------------------------

def find_signal_by_event_id(event_id: str) -> Optional[Dict[str, Any]]:
    """Return an already-stored signal with this event_id, if any."""
    if not event_id:
        return None
    with get_db() as conn:
        row = conn.execute(
            "SELECT * FROM signals WHERE event_id=?", (event_id,)
        ).fetchone()
        return dict(row) if row else None


def count_commands_for_signal(signal_id: int) -> int:
    with get_db() as conn:
        row = conn.execute(
            "SELECT COUNT(*) AS n FROM commands WHERE signal_id=?", (signal_id,)
        ).fetchone()
        return row["n"] if row else 0


def insert_signal(event: Dict[str, Any]) -> int:
    with get_db() as conn:
        cur = conn.execute(
            """INSERT INTO signals
               (event_id, event_type, symbol, direction, volume, entry_price, sl, tp,
                order_type, ticket_id, position_id, close_volume, close_price,
                timestamp, raw_payload)
               VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                event.get("event_id"),
                event.get("event_type"),
                event.get("symbol", ""),
                event.get("direction"),
                event.get("volume"),
                event.get("entry_price"),
                event.get("sl"),
                event.get("tp"),
                event.get("order_type", "MARKET"),
                event.get("ticket_id", ""),
                event.get("position_id"),
                event.get("close_volume"),
                event.get("close_price"),
                event.get("timestamp", datetime.utcnow().isoformat()),
                json.dumps(event),
            ),
        )
        return cur.lastrowid


def mark_signal_processed(signal_id: int):
    with get_db() as conn:
        conn.execute("UPDATE signals SET processed=1 WHERE id=?", (signal_id,))


# ---------------------------------------------------------------------------
# Command helpers
# ---------------------------------------------------------------------------

def insert_command(
    signal_id: Optional[int],
    account_id: str,
    platform: str,
    command_type: str,
    payload: Dict[str, Any],
    fallback_sized: bool = False,
) -> int:
    with get_db() as conn:
        cur = conn.execute(
            """INSERT INTO commands
               (signal_id, account_id, platform, command_type, payload, fallback_sized)
               VALUES (?,?,?,?,?,?)""",
            (signal_id, account_id, platform, command_type,
             json.dumps(payload), int(fallback_sized)),
        )
        return cur.lastrowid


def fetch_pending_commands(account_id: str) -> List[Dict[str, Any]]:
    """Fetch PENDING commands and atomically mark them DISPATCHED."""
    with get_db() as conn:
        rows = conn.execute(
            """SELECT * FROM commands
               WHERE account_id=? AND status='PENDING'
               ORDER BY id ASC""",
            (account_id,),
        ).fetchall()
        if rows:
            ids = [r["id"] for r in rows]
            placeholders = ",".join("?" * len(ids))
            conn.execute(
                f"""UPDATE commands SET status='DISPATCHED',
                    dispatched_at=datetime('now')
                    WHERE id IN ({placeholders})""",
                ids,
            )
        return [dict(r) for r in rows]


def update_command_result(
    cmd_id: int, status: str, clone_ticket: Optional[str], message: str
):
    with get_db() as conn:
        conn.execute(
            """UPDATE commands
               SET status=?, clone_ticket=?, result=?,
                   completed_at=datetime('now')
               WHERE id=?""",
            (status, clone_ticket, message, cmd_id),
        )


def increment_retry(cmd_id: int, max_retries: int = 3) -> bool:
    """Increment retry count. Returns True if still under max_retries."""
    with get_db() as conn:
        conn.execute(
            "UPDATE commands SET retry_count=retry_count+1 WHERE id=?", (cmd_id,)
        )
        row = conn.execute(
            "SELECT retry_count FROM commands WHERE id=?", (cmd_id,)
        ).fetchone()
        return row and row["retry_count"] <= max_retries


def fetch_failed_commands(max_retries: int = 3) -> List[Dict[str, Any]]:
    with get_db() as conn:
        rows = conn.execute(
            """SELECT * FROM commands
               WHERE status='FAILED' AND retry_count < ?
               ORDER BY id ASC""",
            (max_retries,),
        ).fetchall()
        return [dict(r) for r in rows]


# ---------------------------------------------------------------------------
# Account state helpers
# ---------------------------------------------------------------------------

def upsert_account_state(account_id: str, balance: float, equity: float,
                         currency: Optional[str] = None):
    today = date.today().isoformat()
    with get_db() as conn:
        if currency:
            conn.execute(
                """INSERT INTO account_state (account_id, currency) VALUES (?,?)
                   ON CONFLICT(account_id) DO UPDATE SET currency=excluded.currency""",
                (account_id, currency),
            )
        conn.execute(
            """INSERT INTO account_state (account_id, balance, equity, last_seen)
               VALUES (?,?,?,datetime('now'))
               ON CONFLICT(account_id) DO UPDATE SET
                   balance=excluded.balance,
                   equity=excluded.equity,
                   last_seen=excluded.last_seen""",
            (account_id, balance, equity),
        )
        # Initialise daily_pnl row if this is the first check-in today
        conn.execute(
            """INSERT INTO daily_pnl (account_id, date, starting_balance)
               VALUES (?,?,?)
               ON CONFLICT(account_id, date) DO NOTHING""",
            (account_id, today, balance),
        )
        # Refresh PnL % based on current equity vs starting balance
        row = conn.execute(
            "SELECT starting_balance FROM daily_pnl WHERE account_id=? AND date=?",
            (account_id, today),
        ).fetchone()
        if row and row["starting_balance"]:
            pnl_pct = (equity - row["starting_balance"]) / row["starting_balance"] * 100
            conn.execute(
                "UPDATE daily_pnl SET current_pnl_pct=? WHERE account_id=? AND date=?",
                (pnl_pct, account_id, today),
            )


def get_account_state(account_id: str) -> Optional[Dict[str, Any]]:
    with get_db() as conn:
        row = conn.execute(
            "SELECT * FROM account_state WHERE account_id=?", (account_id,)
        ).fetchone()
        return dict(row) if row else None


def set_circuit_broken(account_id: str, broken: bool, reason: str = ""):
    with get_db() as conn:
        conn.execute(
            """UPDATE account_state
               SET circuit_broken=?, broken_reason=?
               WHERE account_id=?""",
            (int(broken), reason, account_id),
        )
        today = date.today().isoformat()
        if broken:
            conn.execute(
                """UPDATE daily_pnl SET circuit_broken=1
                   WHERE account_id=? AND date=?""",
                (account_id, today),
            )


def is_circuit_broken(account_id: str) -> bool:
    with get_db() as conn:
        row = conn.execute(
            "SELECT circuit_broken FROM account_state WHERE account_id=?",
            (account_id,),
        ).fetchone()
        return bool(row and row["circuit_broken"])


def get_daily_pnl(account_id: str) -> Optional[Dict[str, Any]]:
    today = date.today().isoformat()
    with get_db() as conn:
        row = conn.execute(
            "SELECT * FROM daily_pnl WHERE account_id=? AND date=?",
            (account_id, today),
        ).fetchone()
        return dict(row) if row else None


# ---------------------------------------------------------------------------
# Clone position tracking
# ---------------------------------------------------------------------------

def upsert_clone_position(
    account_id: str,
    main_ticket: str,
    clone_ticket: Optional[str],
    symbol: str,
    direction: str,
    volume: float,
    entry_price: Optional[float],
    sl: Optional[float],
    tp: Optional[float],
    main_volume: Optional[float] = None,
):
    """Insert or update a tracked clone position.

    ``volume`` is the clone's own size and is only meaningful once the
    Executor has reported a fill; a 0 here never overwrites a known size.
    ``main_volume`` is the master's size, used for partial-close ratios.
    """
    with get_db() as conn:
        conn.execute(
            """INSERT INTO clone_positions
               (account_id, main_ticket, clone_ticket, symbol, direction,
                volume, main_volume, entry_price, sl, tp)
               VALUES (?,?,?,?,?,?,?,?,?,?)
               ON CONFLICT(account_id, main_ticket) DO UPDATE SET
                   clone_ticket=COALESCE(excluded.clone_ticket, clone_ticket),
                   sl=excluded.sl,
                   tp=excluded.tp,
                   main_volume=COALESCE(excluded.main_volume, main_volume),
                   -- never clobber a confirmed fill size with a placeholder 0
                   volume=CASE WHEN excluded.volume > 0
                               THEN excluded.volume ELSE volume END""",
            (account_id, main_ticket, clone_ticket, symbol, direction,
             volume or 0, main_volume, entry_price, sl, tp),
        )


def set_clone_volume(account_id: str, main_ticket: str, volume: float):
    """Record the clone's actual filled size, as reported by the Executor."""
    with get_db() as conn:
        conn.execute(
            """UPDATE clone_positions SET volume=?
               WHERE account_id=? AND main_ticket=? AND status='OPEN'""",
            (volume, account_id, main_ticket),
        )


def reduce_clone_volume(account_id: str, main_ticket: str, closed_volume: float):
    """Decrement tracked size after a confirmed partial close.

    Closes the row outright if the remaining size rounds to nothing, so a
    partial close that happens to flatten the position doesn't leave a
    phantom open row behind.
    """
    with get_db() as conn:
        row = conn.execute(
            """SELECT volume FROM clone_positions
               WHERE account_id=? AND main_ticket=? AND status='OPEN'""",
            (account_id, main_ticket),
        ).fetchone()
        if not row:
            return
        remaining = round((row["volume"] or 0) - closed_volume, 2)
        if remaining <= 0:
            conn.execute(
                """UPDATE clone_positions
                   SET volume=0, status='CLOSED', closed_at=datetime('now')
                   WHERE account_id=? AND main_ticket=? AND status='OPEN'""",
                (account_id, main_ticket),
            )
        else:
            conn.execute(
                """UPDATE clone_positions SET volume=?
                   WHERE account_id=? AND main_ticket=? AND status='OPEN'""",
                (remaining, account_id, main_ticket),
            )


def close_clone_position(account_id: str, main_ticket: str):
    with get_db() as conn:
        conn.execute(
            """UPDATE clone_positions
               SET status='CLOSED', closed_at=datetime('now')
               WHERE account_id=? AND main_ticket=? AND status='OPEN'""",
            (account_id, main_ticket),
        )


def get_open_clone_positions(account_id: str) -> List[Dict[str, Any]]:
    with get_db() as conn:
        rows = conn.execute(
            "SELECT * FROM clone_positions WHERE account_id=? AND status='OPEN'",
            (account_id,),
        ).fetchall()
        return [dict(r) for r in rows]


def get_clone_position(account_id: str, main_ticket: str) -> Optional[Dict[str, Any]]:
    with get_db() as conn:
        row = conn.execute(
            "SELECT * FROM clone_positions WHERE account_id=? AND main_ticket=?",
            (account_id, main_ticket),
        ).fetchone()
        return dict(row) if row else None


def update_clone_position_sltp(account_id: str, main_ticket: str,
                                sl: Optional[float], tp: Optional[float]):
    """Keep SL/TP in sync after a successful MODIFY_SLTP command."""
    with get_db() as conn:
        conn.execute(
            """UPDATE clone_positions SET sl=?, tp=?
               WHERE account_id=? AND main_ticket=? AND status='OPEN'""",
            (sl, tp, account_id, main_ticket),
        )


# ---------------------------------------------------------------------------
# News TP backup helpers
# ---------------------------------------------------------------------------

def backup_news_tp(account_id: str, main_ticket: str, clone_ticket: Optional[str],
                    symbol: str, original_tp: float, original_sl: Optional[float],
                    event_name: str):
    with get_db() as conn:
        # Avoid double-backup: only insert if no ACTIVE backup for this position
        existing = conn.execute(
            """SELECT id FROM news_tp_backup
               WHERE account_id=? AND main_ticket=? AND status='ACTIVE'""",
            (account_id, main_ticket),
        ).fetchone()
        if existing:
            return
        conn.execute(
            """INSERT INTO news_tp_backup
               (account_id, main_ticket, clone_ticket, symbol,
                original_tp, original_sl, event_name)
               VALUES (?,?,?,?,?,?,?)""",
            (account_id, main_ticket, clone_ticket, symbol,
             original_tp, original_sl, event_name),
        )


def get_active_news_tp_backups() -> List[Dict[str, Any]]:
    with get_db() as conn:
        rows = conn.execute(
            "SELECT * FROM news_tp_backup WHERE status='ACTIVE' ORDER BY id ASC"
        ).fetchall()
        return [dict(r) for r in rows]


def mark_news_tp_restored(backup_id: int):
    with get_db() as conn:
        conn.execute(
            """UPDATE news_tp_backup
               SET status='RESTORED', restored_at=datetime('now')
               WHERE id=?""",
            (backup_id,),
        )


# ---------------------------------------------------------------------------
# Status / audit queries
# ---------------------------------------------------------------------------

def get_recent_signals(limit: int = 50) -> List[Dict[str, Any]]:
    with get_db() as conn:
        rows = conn.execute(
            """SELECT * FROM signals WHERE event_type NOT LIKE 'RECONCILE%'
               ORDER BY id DESC LIMIT ?""", (limit,)
        ).fetchall()
        return [dict(r) for r in rows]


def get_recent_commands(limit: int = 100) -> List[Dict[str, Any]]:
    with get_db() as conn:
        rows = conn.execute(
            "SELECT * FROM commands ORDER BY id DESC LIMIT ?", (limit,)
        ).fetchall()
        return [dict(r) for r in rows]


# ---------------------------------------------------------------------------
# Runtime account overrides (set from the dashboard)
# ---------------------------------------------------------------------------

def save_account_overrides(account_id: str, overrides: Dict[str, Any]):
    with get_db() as conn:
        conn.execute(
            """INSERT INTO account_overrides (account_id, payload, updated_at)
               VALUES (?,?,datetime('now'))
               ON CONFLICT(account_id) DO UPDATE SET
                   payload=excluded.payload,
                   updated_at=excluded.updated_at""",
            (account_id, json.dumps(overrides)),
        )


def load_all_account_overrides() -> Dict[str, Dict[str, Any]]:
    with get_db() as conn:
        rows = conn.execute("SELECT * FROM account_overrides").fetchall()
    out: Dict[str, Dict[str, Any]] = {}
    for r in rows:
        try:
            out[r["account_id"]] = json.loads(r["payload"])
        except (json.JSONDecodeError, TypeError):
            continue
    return out


# ---------------------------------------------------------------------------
# Stranded command sweep
# ---------------------------------------------------------------------------

def fetch_stale_dispatched(timeout_seconds: int = 120) -> List[Dict[str, Any]]:
    """Commands handed to an Executor that never reported a result.

    fetch_pending_commands() flips rows to DISPATCHED at fetch time, but only
    FAILED rows were ever retried -- so if an Executor died between receiving
    a command and acknowledging it, that command sat here forever: never
    retried, never alerted, the trade simply not copied.
    """
    with get_db() as conn:
        rows = conn.execute(
            """SELECT * FROM commands
               WHERE status='DISPATCHED'
                 AND dispatched_at IS NOT NULL
                 AND dispatched_at <= datetime('now', ?)
               ORDER BY id ASC""",
            (f"-{int(timeout_seconds)} seconds",),
        ).fetchall()
        return [dict(r) for r in rows]


def requeue_command(cmd_id: int):
    with get_db() as conn:
        conn.execute(
            """UPDATE commands
               SET status='PENDING', retry_count=retry_count+1, dispatched_at=NULL
               WHERE id=?""",
            (cmd_id,),
        )


def fail_command(cmd_id: int, reason: str):
    with get_db() as conn:
        conn.execute(
            """UPDATE commands
               SET status='FAILED', result=?, completed_at=datetime('now')
               WHERE id=?""",
            (reason, cmd_id),
        )


# ---------------------------------------------------------------------------
# Retry / failure helpers
# ---------------------------------------------------------------------------

def failed_long_enough(cmd_id: int, backoff_seconds: int) -> bool:
    """True once a FAILED command has waited out its retry backoff.

    _RETRY_BACKOFF was defined but never applied, so failures were re-sent
    every 20 s regardless of attempt number.
    """
    with get_db() as conn:
        row = conn.execute(
            """SELECT 1 FROM commands
               WHERE id=? AND (completed_at IS NULL
                     OR completed_at <= datetime('now', ?))""",
            (cmd_id, f"-{int(backoff_seconds)} seconds"),
        ).fetchone()
        return row is not None


def exhaust_retries(cmd_id: int, max_retries: int):
    with get_db() as conn:
        conn.execute(
            "UPDATE commands SET retry_count=? WHERE id=?", (max_retries, cmd_id)
        )


def mark_clone_position_failed(account_id: str, main_ticket: str):
    """An OPEN that never executed must not linger as an OPEN clone row —
    the news guard and reconciler would keep acting on a phantom position."""
    with get_db() as conn:
        conn.execute(
            """UPDATE clone_positions
               SET status='FAILED', closed_at=datetime('now')
               WHERE account_id=? AND main_ticket=? AND status='OPEN'
                 AND (clone_ticket IS NULL OR clone_ticket='')""",
            (account_id, main_ticket),
        )


def is_new_day_since_break(account_id: str) -> bool:
    """True when today's daily_pnl row exists and was never circuit-broken,
    i.e. the breaker currently set was tripped on an earlier day."""
    today = date.today().isoformat()
    with get_db() as conn:
        row = conn.execute(
            "SELECT circuit_broken FROM daily_pnl WHERE account_id=? AND date=?",
            (account_id, today),
        ).fetchone()
        return bool(row) and not row["circuit_broken"]


def update_news_tp_backup(account_id: str, main_ticket: str, new_tp: float,
                          symbol: str = "", sl: Optional[float] = None):
    """Master set/changed its TP mid-window: restore THAT value afterwards.
    Creates the backup if the position had no TP when the window opened."""
    with get_db() as conn:
        cur = conn.execute(
            """UPDATE news_tp_backup SET original_tp=?, original_sl=?
               WHERE account_id=? AND main_ticket=? AND status='ACTIVE'""",
            (new_tp, sl, account_id, main_ticket),
        )
        if cur.rowcount == 0:
            conn.execute(
                """INSERT INTO news_tp_backup
                   (account_id, main_ticket, symbol, original_tp, original_sl, event_name)
                   VALUES (?,?,?,?,?,?)""",
                (account_id, main_ticket, symbol, new_tp, sl, "set during news window"),
            )


def find_command_payload(account_id: str, command_type: str,
                         main_ticket: str) -> Optional[Dict[str, Any]]:
    """Payload of the most recent live (not failed) command of this type for a
    master ticket (used to learn how a pending order was copied)."""
    with get_db() as conn:
        rows = conn.execute(
            """SELECT payload FROM commands
               WHERE account_id=? AND command_type=?
                 AND status IN ('SUCCESS','PENDING','DISPATCHED')
               ORDER BY id DESC LIMIT 50""",
            (account_id, command_type),
        ).fetchall()
    for r in rows:
        try:
            p = json.loads(r["payload"])
        except (TypeError, json.JSONDecodeError):
            continue
        if str(p.get("main_ticket")) == str(main_ticket):
            return p
    return None


# ---------------------------------------------------------------------------
# Equity history (dashboard chart)
# ---------------------------------------------------------------------------

_EQUITY_MIN_GAP_SECONDS = 60


def record_equity_point(account_id: str, balance: float, equity: float):
    """Store an equity sample, at most one per minute per account."""
    with get_db() as conn:
        recent = conn.execute(
            """SELECT 1 FROM equity_points
               WHERE account_id=? AND ts > datetime('now', ?) LIMIT 1""",
            (account_id, f"-{_EQUITY_MIN_GAP_SECONDS} seconds"),
        ).fetchone()
        if recent:
            return
        conn.execute(
            "INSERT INTO equity_points (account_id, balance, equity) VALUES (?,?,?)",
            (account_id, balance, equity),
        )


def get_equity_points(account_id: str, hours: int = 24,
                      limit: int = 300) -> List[Dict[str, Any]]:
    with get_db() as conn:
        rows = [dict(r) for r in conn.execute(
            """SELECT ts, balance, equity FROM equity_points
               WHERE account_id=? AND ts > datetime('now', ?)
               ORDER BY ts ASC""",
            (account_id, f"-{int(hours)} hours"),
        ).fetchall()]
    if len(rows) > limit:                    # thin evenly, always keep the last
        step = len(rows) / limit
        rows = [rows[int(i * step)] for i in range(limit - 1)] + [rows[-1]]
    return rows


def purge_old_equity_points(days: int = 30):
    with get_db() as conn:
        conn.execute("DELETE FROM equity_points WHERE ts < datetime('now', ?)",
                     (f"-{int(days)} days",))

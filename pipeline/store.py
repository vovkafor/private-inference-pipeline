from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
import sqlite3
import time
from typing import Callable, Dict, Iterator, List, Optional
from uuid import uuid4


class Conflict(ValueError):
    """An operation conflicts with the stored request or state."""


@dataclass(frozen=True)
class Claim:
    job_id: str
    token: str
    route: str
    prompt: str
    attempt: int
    cycle: int


MAX_ATTEMPTS = 3
MAX_REDRIVES = 1
MAX_PROMPT_BYTES = 16_384
MAX_UNITS = 10**12
MAX_LEASE = 600.0
MAX_RETRY_DELAY = 300.0
PUBLIC_FIELDS = (
    "id", "route", "reason", "state", "attempt", "cycle", "cost", "hold",
    "last_error", "created", "finished",
)


class Store:
    def __init__(self, path: Path, now: Callable[[], float] = time.time):
        self.path = path
        self.now = now

    @contextmanager
    def db(self, write: bool = False) -> Iterator[sqlite3.Connection]:
        mode = "rw" if write else "ro"
        conn = sqlite3.connect(self.path.resolve().as_uri() + f"?mode={mode}", uri=True)
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA foreign_keys = ON")
            if write:
                conn.execute("PRAGMA synchronous = FULL")
            conn.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            yield conn
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
        finally:
            conn.close()

    def initialize(self, cap: int, price: int) -> None:
        if not 0 <= cap <= MAX_UNITS or not 0 < price <= MAX_UNITS:
            raise ValueError("budget and price must be integer units within range")
        # Restrict new database files independently of the caller's umask.
        self.path.touch(mode=0o600, exist_ok=True)
        conn = sqlite3.connect(self.path)
        try:
            conn.execute("PRAGMA journal_mode = WAL")
            conn.executescript(Path(__file__).with_name("schema.sql").read_text())
        finally:
            conn.close()
        with self.db(write=True) as conn:
            conn.execute("INSERT OR IGNORE INTO budget(id, cap, price) VALUES (1, ?, ?)", (cap, price))
            row = conn.execute("SELECT cap, price FROM budget WHERE id=1").fetchone()
            if tuple(row) != (cap, price):
                raise Conflict("queue budget and price are immutable")

    def bind_worker(self, profile: str, external_enabled: bool) -> None:
        with self.db(write=True) as conn:
            row = conn.execute("SELECT cap,price,worker_profile FROM budget WHERE id=1").fetchone()
            if row["cap"] >= row["price"] and not external_enabled:
                raise ValueError("a queue that can route externally requires an external provider")
            if row["worker_profile"] is None:
                conn.execute("UPDATE budget SET worker_profile=? WHERE id=1", (profile,))
            elif row["worker_profile"] != profile:
                raise Conflict("worker provider profile does not match the queue")

    @staticmethod
    def _event(conn: sqlite3.Connection, job_id: str, now: float, kind: str,
               code: Optional[str] = None) -> None:
        conn.execute(
            """INSERT INTO events(job_id,time,kind,attempt,cycle,code)
               SELECT id,?,?,attempt,cycle,? FROM jobs WHERE id=?""",
            (now, kind, code, job_id),
        )

    @staticmethod
    def _reserve(conn: sqlite3.Connection, cost: int) -> bool:
        return conn.execute(
            """UPDATE budget SET reserved=reserved+?
               WHERE id=1 AND spent+reserved+?<=cap""", (cost, cost)
        ).rowcount == 1

    @staticmethod
    def _settle(conn: sqlite3.Connection, row: sqlite3.Row, billed: bool) -> None:
        held = row["hold"]
        conn.execute("UPDATE budget SET reserved=reserved-?, spent=spent+? WHERE id=1",
                     (held, held if billed else 0))
        conn.execute("UPDATE jobs SET hold=0 WHERE id=?", (row["id"],))

    def submit(self, idem: str, privacy: str, prompt: str) -> str:
        if not 1 <= len(idem) <= 128 or not idem.isascii() or not idem.isprintable():
            raise ValueError("idempotency key must be 1–128 printable ASCII characters")
        if privacy not in ("local-only", "external-ok"):
            raise ValueError("invalid privacy policy")
        if not prompt.strip() or len(prompt.encode("utf-8")) > MAX_PROMPT_BYTES:
            raise ValueError("prompt is empty or exceeds 16384 UTF-8 bytes")
        with self.db(write=True) as conn:
            existing = conn.execute("SELECT * FROM jobs WHERE idem=?", (idem,)).fetchone()
            if existing:
                if (existing["privacy"], existing["prompt"]) != (privacy, prompt):
                    raise Conflict("idempotency key already belongs to a different request")
                return str(existing["id"])
            route, reason, cost = "local", "privacy", 0
            if privacy == "external-ok":
                price = conn.execute("SELECT price FROM budget WHERE id=1").fetchone()[0]
                if self._reserve(conn, price):
                    route, reason, cost = "external", "budget_reserved", price
                else:
                    reason = "budget_fallback"
            now = self.now()
            job_id = uuid4().hex
            conn.execute(
                """INSERT INTO jobs(id,idem,privacy,prompt,route,reason,cost,hold,state,available,created)
                   VALUES (?,?,?,?,?,?,?,?,'queued',?,?)""",
                (job_id, idem, privacy, prompt, route, reason, cost, cost, now, now),
            )
            self._event(conn, job_id, now, "submitted", reason)
            return job_id

    def _end(self, conn: sqlite3.Connection, row: sqlite3.Row, now: float, state: str,
             code: Optional[str] = None, result: Optional[str] = None, billed: bool = False) -> None:
        if state != "uncertain":
            self._settle(conn, row, billed=billed or state == "succeeded")
        conn.execute(
            """UPDATE jobs SET state=?,last_error=?,result=?,finished=?,lease_until=NULL,
               lease_token=NULL,dispatched=0 WHERE id=?""",
            (state, code, result, now, row["id"]),
        )
        self._event(conn, row["id"], now, state, code)

    def _recover(self, conn: sqlite3.Connection, now: float) -> None:
        expired = conn.execute(
            """SELECT * FROM jobs WHERE state='running' AND lease_until<=?
               ORDER BY lease_until LIMIT 100""", (now,)
        ).fetchall()
        for row in expired:
            if row["route"] == "external" and row["dispatched"]:
                self._end(conn, row, now, "uncertain", "lease_expired_after_dispatch")
            elif row["attempt"] >= MAX_ATTEMPTS:
                self._end(conn, row, now, "dead", "lease_expired")
            else:
                conn.execute(
                    """UPDATE jobs SET state='queued',lease_until=NULL,lease_token=NULL,
                       dispatched=0,available=?,last_error='lease_expired' WHERE id=?""",
                    (now, row["id"]),
                )
                self._event(conn, row["id"], now, "recovered", "lease_expired")

    def claim(self, lease: float, job_id: Optional[str] = None) -> Optional[Claim]:
        if not 0 < lease <= MAX_LEASE:
            raise ValueError("lease must be between zero and 600 seconds")
        with self.db(write=True) as conn:
            now = self.now()
            self._recover(conn, now)
            row = conn.execute(
                """SELECT * FROM jobs WHERE state='queued' AND available<=?
                   AND (? IS NULL OR id=?) ORDER BY available, created, id LIMIT 1""",
                (now, job_id, job_id),
            ).fetchone()
            if not row:
                return None
            token = uuid4().hex
            conn.execute(
                """UPDATE jobs SET state='running',attempt=attempt+1,lease_until=?,lease_token=?
                   WHERE id=?""", (now + lease, token, row["id"]),
            )
            self._event(conn, row["id"], now, "claimed")
            return Claim(row["id"], token, row["route"], row["prompt"], row["attempt"] + 1,
                         row["cycle"])

    @staticmethod
    def _owned(conn: sqlite3.Connection, claim: Claim, now: float) -> Optional[sqlite3.Row]:
        return conn.execute(
            """SELECT * FROM jobs WHERE id=? AND state='running'
               AND lease_token=? AND lease_until>?""", (claim.job_id, claim.token, now)
        ).fetchone()

    def begin(self, claim: Claim) -> bool:
        with self.db(write=True) as conn:
            now = self.now()
            row = self._owned(conn, claim, now)
            if not row or row["dispatched"]:
                return False
            conn.execute("UPDATE jobs SET dispatched=1 WHERE id=?", (claim.job_id,))
            self._event(conn, claim.job_id, now, "dispatched")
            return True

    def finish(self, claim: Claim, *, result: Optional[str] = None,
               code: Optional[str] = None, retry_after: float = 0,
               retryable: bool = False, uncertain: bool = False) -> bool:
        with self.db(write=True) as conn:
            now = self.now()
            row = self._owned(conn, claim, now)
            if not row or not row["dispatched"]:
                return False
            if result is not None:
                self._end(conn, row, now, "succeeded", result=result)
            elif uncertain:
                self._end(conn, row, now, "uncertain", code)
            elif retryable and row["attempt"] < MAX_ATTEMPTS:
                delay = min(MAX_RETRY_DELAY, max(retry_after, 2 ** (row["attempt"] - 1)))
                conn.execute(
                    """UPDATE jobs SET state='queued',available=?,lease_until=NULL,
                       lease_token=NULL,dispatched=0,last_error=? WHERE id=?""",
                    (now + delay, code, claim.job_id),
                )
                self._event(conn, claim.job_id, now, "retry_scheduled", code)
            else:
                self._end(conn, row, now, "dead", code)
            return True

    def redrive(self, job_id: str) -> None:
        with self.db(write=True) as conn:
            row = self._get(conn, job_id)
            if (row["state"] != "dead" or row["cycle"] >= MAX_REDRIVES
                    or row["last_error"] == "confirmed_billed"):
                raise Conflict("only a dead job with a remaining redrive can be requeued")
            if row["cost"] and not self._reserve(conn, row["cost"]):
                raise Conflict("insufficient budget to redrive on the original route")
            now = self.now()
            conn.execute(
                """UPDATE jobs SET state='queued',available=?,attempt=0,cycle=cycle+1,
                   hold=cost,finished=NULL,last_error=NULL WHERE id=?""", (now, job_id),
            )
            self._event(conn, job_id, now, "redriven")

    def resolve(self, job_id: str, billed: bool) -> None:
        with self.db(write=True) as conn:
            row = self._get(conn, job_id)
            if row["state"] != "uncertain":
                raise Conflict("only an uncertain job requires reconciliation")
            now = self.now()
            self._end(conn, row, now, "dead",
                      "confirmed_billed" if billed else "confirmed_not_billed", billed=billed)

    @staticmethod
    def _get(conn: sqlite3.Connection, job_id: str) -> sqlite3.Row:
        row = conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise ValueError("unknown job id")
        return row

    def report(self, job_id: Optional[str] = None) -> Dict[str, object]:
        fields = ", ".join(PUBLIC_FIELDS)
        with self.db() as conn:
            if job_id is not None:
                self._get(conn, job_id)
            jobs = conn.execute(
                f"SELECT {fields} FROM jobs WHERE (? IS NULL OR id=?) ORDER BY created,id",
                (job_id, job_id),
            )
            events = conn.execute(
                "SELECT * FROM events WHERE (? IS NULL OR job_id=?) ORDER BY seq",
                (job_id, job_id),
            )
            budget = conn.execute("SELECT cap,price,reserved,spent FROM budget WHERE id=1").fetchone()
            return {
                "budget": dict(budget),
                "jobs": [dict(row) for row in jobs],
                "events": [dict(row) for row in events],
            }

    def dead_letters(self) -> List[Dict[str, object]]:
        fields = ", ".join(PUBLIC_FIELDS)
        with self.db() as conn:
            rows = conn.execute(
                f"SELECT {fields} FROM jobs WHERE state IN ('dead','uncertain') ORDER BY finished,id"
            )
            return [dict(row) for row in rows]

    def result(self, job_id: str) -> str:
        with self.db() as conn:
            row = self._get(conn, job_id)
            if row["state"] != "succeeded":
                raise Conflict("job has no committed result")
            return str(row["result"])

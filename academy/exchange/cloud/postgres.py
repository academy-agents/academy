"""Postgres mailbox backend (prototype, for discussion).

Implements the part of the
[`MailboxBackend`][academy.exchange.cloud.backend.MailboxBackend] protocol
that sending and receiving messages needs (create_mailbox, check_mailbox,
terminate, get, put, update_heartbeat), with this design:

* Each operation is one SQL statement, so one round trip.
* Waiting listeners live in this process's memory, not in the database. One
  connection per process LISTENs on a single channel. `put` NOTIFYs with the
  destination mailbox id, and the woken listener claims the oldest message
  with `FOR UPDATE SKIP LOCKED`.
* Heartbeats are collected in memory and written once a second in one
  statement (optional, to compare with one write per heartbeat).
* Optionally (`track_requests=True`), every request's lifecycle is recorded
  in `request_log`: queued, delivered, then completed, failed or cancelled,
  with a timestamp for each step. Each change happens in the same statement
  that moves the message. In this mode `request_log` replaces the `requests`
  table.

Left out: shares, discover, agent_stats, heartbeat_status, expiry, and
reconnecting the LISTEN connection. Ownership is checked against the owner
column only. The backend is not yet wired into the exchange's configuration.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from typing import Any

import asyncpg

from academy.exception import BadEntityIdError
from academy.exception import ForbiddenError
from academy.exception import MailboxTerminatedError
from academy.exception import MessageTooLargeError
from academy.exchange.cloud.client_info import ClientInfo
from academy.exchange.mailbox_status import MailboxStatus
from academy.exchange.transport import _respond_pending_requests_on_terminate
from academy.identifier import EntityId
from academy.message import Header
from academy.message import Message

logger = logging.getLogger(__name__)

CHANNEL = 'academy_mailbox'
ACTIVE = 1
TERMINATED = 2

SCHEMA = """
CREATE TABLE IF NOT EXISTS mailboxes (
    id uuid PRIMARY KEY,
    owner text NOT NULL,
    status smallint NOT NULL,
    agent_mro text[],
    heartbeat timestamptz,
    completions bigint NOT NULL DEFAULT 0,
    outgoing bigint NOT NULL DEFAULT 0,
    created_at timestamptz NOT NULL DEFAULT now(),
    terminated_at timestamptz
) WITH (fillfactor = 70);  -- room for HOT updates of heartbeat and counters

CREATE TABLE IF NOT EXISTS messages (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    mailbox_id uuid NOT NULL,
    body bytea NOT NULL
);
CREATE INDEX IF NOT EXISTS messages_mailbox_idx ON messages (mailbox_id, id);

ALTER TABLE messages ADD COLUMN IF NOT EXISTS request_tag uuid;

-- Every request's lifecycle (tracking mode). Rows stay after a request ends,
-- so history can be queried; a real backend would partition by time and drop
-- old partitions.
CREATE TABLE IF NOT EXISTS request_log (
    tag uuid PRIMARY KEY,
    src uuid NOT NULL,
    dest uuid NOT NULL,
    action text NOT NULL,
    -- 1 queued, 2 delivered, 3 completed, 4 failed, 5 cancelled
    state smallint NOT NULL,
    header text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    delivered_at timestamptz,
    finished_at timestamptz
);
-- Open requests only: stays small however long the history grows.
CREATE INDEX IF NOT EXISTS request_log_open_idx
    ON request_log (dest, created_at)
    WHERE state <= 2;
CREATE INDEX IF NOT EXISTS request_log_dest_idx ON request_log (dest);
CREATE INDEX IF NOT EXISTS request_log_created_idx
    ON request_log USING brin (created_at);  -- codespell:ignore brin

-- In-flight requests, keyed by the mailbox that must answer them.
CREATE TABLE IF NOT EXISTS requests (
    mailbox_id uuid NOT NULL,
    tag uuid NOT NULL,
    header text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (mailbox_id, tag)
);
"""

# $1 dest, $2 body, $3 client id, $4 is request, $5 tag, $6 header, $7 src
PUT_SQL = f"""
WITH mb AS (
    SELECT status, owner FROM mailboxes WHERE id = $1
), ins AS (
    INSERT INTO messages (mailbox_id, body)
    SELECT $1, $2 FROM mb WHERE mb.status = {ACTIVE} AND mb.owner = $3
    RETURNING mailbox_id
), req AS (
    INSERT INTO requests (mailbox_id, tag, header)
    SELECT $1, $5, $6 FROM ins WHERE $4
    ON CONFLICT DO NOTHING
), outgoing AS (
    UPDATE mailboxes SET outgoing = outgoing + 1
    WHERE $4 AND id = $7 AND EXISTS (SELECT 1 FROM ins)
), done AS (
    DELETE FROM requests
    WHERE NOT $4 AND mailbox_id = $7 AND tag = $5
      AND EXISTS (SELECT 1 FROM ins)
    RETURNING mailbox_id
), completed AS (
    UPDATE mailboxes SET completions = completions + 1
    WHERE id IN (SELECT mailbox_id FROM done)
), notify AS MATERIALIZED (
    SELECT pg_notify('{CHANNEL}', $1::text) FROM ins
)
SELECT mb.status, mb.owner, (SELECT count(*) FROM notify) AS queued FROM mb
"""

# $1 mailbox, $2 client id
CLAIM_SQL = f"""
WITH mb AS (
    SELECT status, owner FROM mailboxes WHERE id = $1
), claimed AS (
    DELETE FROM messages
    WHERE id = (
        SELECT m.id FROM messages m
        WHERE m.mailbox_id = $1
          AND EXISTS (
              SELECT 1 FROM mb WHERE mb.status = {ACTIVE} AND mb.owner = $2
          )
        ORDER BY m.id
        LIMIT 1
        FOR UPDATE SKIP LOCKED
    )
    RETURNING body
)
SELECT mb.status, mb.owner, (SELECT body FROM claimed) AS body FROM mb
"""

# $1 mailbox, $2 client id
TERMINATE_SQL = f"""
WITH mb AS (
    UPDATE mailboxes SET status = {TERMINATED}, terminated_at = now()
    WHERE id = $1 AND owner = $2 AND status = {ACTIVE}
    RETURNING id
), dropped AS (
    DELETE FROM messages WHERE mailbox_id IN (SELECT id FROM mb)
), pending AS (
    DELETE FROM requests WHERE mailbox_id IN (SELECT id FROM mb)
    RETURNING header
), notify AS MATERIALIZED (
    SELECT pg_notify('{CHANNEL}', id::text) FROM mb
)
SELECT (SELECT count(*) FROM notify) AS terminated,
       (SELECT coalesce(array_agg(header), '{{}}') FROM pending) AS headers
"""


# Tracking mode. $8 action, $9 failed (responses only).
PUT_TRACKED_SQL = f"""
WITH mb AS (
    SELECT status, owner FROM mailboxes WHERE id = $1
), ins AS (
    INSERT INTO messages (mailbox_id, body, request_tag)
    SELECT $1, $2, CASE WHEN $4 THEN $5::uuid END
    FROM mb WHERE mb.status = {ACTIVE} AND mb.owner = $3
    RETURNING mailbox_id
), opened AS (
    INSERT INTO request_log (tag, src, dest, action, state, header)
    SELECT $5, $7, $1, $8, 1, $6 FROM ins WHERE $4
    ON CONFLICT DO NOTHING
), outgoing AS (
    UPDATE mailboxes SET outgoing = outgoing + 1
    WHERE $4 AND id = $7 AND EXISTS (SELECT 1 FROM ins)
), closed AS (
    UPDATE request_log
    SET state = CASE WHEN $9 THEN 4 ELSE 3 END, finished_at = clock_timestamp()
    WHERE NOT $4 AND tag = $5 AND dest = $7 AND state <= 2
      AND EXISTS (SELECT 1 FROM ins)
    RETURNING dest
), completed AS (
    UPDATE mailboxes SET completions = completions + 1
    WHERE id IN (SELECT dest FROM closed)
), notify AS MATERIALIZED (
    SELECT pg_notify('{CHANNEL}', $1::text) FROM ins
)
SELECT mb.status, mb.owner, (SELECT count(*) FROM notify) AS queued FROM mb
"""

CLAIM_TRACKED_SQL = f"""
WITH mb AS (
    SELECT status, owner FROM mailboxes WHERE id = $1
), claimed AS (
    DELETE FROM messages
    WHERE id = (
        SELECT m.id FROM messages m
        WHERE m.mailbox_id = $1
          AND EXISTS (
              SELECT 1 FROM mb WHERE mb.status = {ACTIVE} AND mb.owner = $2
          )
        ORDER BY m.id
        LIMIT 1
        FOR UPDATE SKIP LOCKED
    )
    RETURNING body, request_tag
), delivered AS (
    UPDATE request_log SET state = 2, delivered_at = clock_timestamp()
    WHERE tag = (SELECT request_tag FROM claimed) AND state = 1
)
SELECT mb.status, mb.owner, (SELECT body FROM claimed) AS body FROM mb
"""

TERMINATE_TRACKED_SQL = f"""
WITH mb AS (
    UPDATE mailboxes SET status = {TERMINATED}, terminated_at = now()
    WHERE id = $1 AND owner = $2 AND status = {ACTIVE}
    RETURNING id
), dropped AS (
    DELETE FROM messages WHERE mailbox_id IN (SELECT id FROM mb)
), pending AS (
    UPDATE request_log SET state = 5, finished_at = clock_timestamp()
    WHERE dest IN (SELECT id FROM mb) AND state <= 2
    RETURNING header
), notify AS MATERIALIZED (
    SELECT pg_notify('{CHANNEL}', id::text) FROM mb
)
SELECT (SELECT count(*) FROM notify) AS terminated,
       (SELECT coalesce(array_agg(header), '{{}}') FROM pending) AS headers
"""

_OK_RESPONSES = {'action-response', 'success-response'}


def _body_field(message: Message[Any], name: str) -> Any:
    body = message.body  # A dict until get_body() parses it.
    return (
        body.get(name) if isinstance(body, dict) else getattr(body, name, None)
    )


class PostgresBackend:
    """Mailbox backend on Postgres (spike prototype)."""

    def __init__(
        self,
        dsn: str,
        *,
        pool_size: int = 20,
        batch_heartbeats: bool = True,
        track_requests: bool = False,
        message_size_limit_kb: int = 512,
    ) -> None:
        self.dsn = dsn
        self.track_requests = track_requests
        self.pool_size = pool_size
        self.batch_heartbeats = batch_heartbeats
        self.message_size_limit = message_size_limit_kb * 1024
        self._pool: asyncpg.Pool | None = None
        self._listen_conn: asyncpg.Connection | None = None
        self._waiters: dict[str, asyncio.Event] = {}
        self._heartbeats: dict[str, set[Any]] = {}
        self._flusher: asyncio.Task[None] | None = None
        self.notifications = 0

    async def start(self) -> None:
        """Open the connection pool and the LISTEN connection."""
        self._pool = await asyncpg.create_pool(
            self.dsn,
            min_size=self.pool_size,
            max_size=self.pool_size,
        )
        self._listen_conn = await asyncpg.connect(self.dsn)
        await self._listen_conn.add_listener(CHANNEL, self._on_notify)
        if self.batch_heartbeats:
            self._flusher = asyncio.create_task(self._flush_heartbeats())

    async def close(self) -> None:
        """Stop the heartbeat flusher and close all connections."""
        if self._flusher is not None:
            self._flusher.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._flusher
        if self._listen_conn is not None:
            await self._listen_conn.close()
        if self._pool is not None:
            await self._pool.close()

    @staticmethod
    async def create_schema(dsn: str) -> None:
        """Create the tables and indexes if they do not exist."""
        conn = await asyncpg.connect(dsn)
        try:
            await conn.execute(SCHEMA)
        finally:
            await conn.close()

    def _on_notify(
        self,
        conn: Any,
        pid: int,
        channel: str,
        payload: str,
    ) -> None:
        self.notifications += 1
        event = self._waiters.get(payload)
        if event is not None:
            event.set()

    @property
    def pool(self) -> asyncpg.Pool:
        """The connection pool. Call `start()` first."""
        assert self._pool is not None, 'call start() first'
        return self._pool

    @staticmethod
    def _check_owner(client: ClientInfo, owner: str) -> None:
        if owner != client.client_id:
            raise ForbiddenError('Client does not have correct permissions.')

    async def check_mailbox(
        self,
        client: ClientInfo,
        uid: EntityId,
    ) -> MailboxStatus:
        """Get the status of a mailbox."""
        row = await self.pool.fetchrow(
            'SELECT status, owner FROM mailboxes WHERE id = $1',
            uid.uid,
        )
        if row is None:
            return MailboxStatus.MISSING
        self._check_owner(client, row['owner'])
        if row['status'] == TERMINATED:
            return MailboxStatus.TERMINATED
        return MailboxStatus.ACTIVE

    async def create_mailbox(
        self,
        client: ClientInfo,
        uid: EntityId,
        agent: tuple[str, ...] | None = None,
    ) -> None:
        """Create a mailbox, or check the owner if it already exists."""
        result = await self.pool.execute(
            'INSERT INTO mailboxes (id, owner, status, agent_mro) '
            f'VALUES ($1, $2, {ACTIVE}, $3) ON CONFLICT (id) DO NOTHING',
            uid.uid,
            client.client_id,
            list(agent) if agent is not None else None,
        )
        if result == 'INSERT 0 0':  # Already exists: only the owner may ask.
            await self.check_mailbox(client, uid)

    async def terminate(self, client: ClientInfo, uid: EntityId) -> None:
        """Close a mailbox and answer its pending requests."""
        sql = TERMINATE_TRACKED_SQL if self.track_requests else TERMINATE_SQL
        row = await self.pool.fetchrow(sql, uid.uid, client.client_id)
        if row['terminated'] == 0:
            # Missing or already terminated is a no-op; another owner is not.
            await self.check_mailbox(client, uid)
            return
        pending = [Header.model_validate_json(h) for h in row['headers']]

        async def send(message: Message[Any]) -> None:
            await self.put(client, message)

        await _respond_pending_requests_on_terminate(pending, send)

    async def update_heartbeat(
        self,
        client: ClientInfo,
        uid: EntityId,
    ) -> None:
        """Record a heartbeat for a mailbox."""
        if self.batch_heartbeats:
            self._heartbeats.setdefault(client.client_id, set()).add(uid.uid)
            return
        await self.pool.execute(
            'UPDATE mailboxes SET heartbeat = now() '
            'WHERE id = $1 AND owner = $2',
            uid.uid,
            client.client_id,
        )

    async def _flush_heartbeats(self) -> None:
        while True:
            await asyncio.sleep(1)
            batches, self._heartbeats = self._heartbeats, {}
            for client_id, uids in batches.items():
                try:
                    await self.pool.execute(
                        'UPDATE mailboxes SET heartbeat = now() '
                        'WHERE id = ANY($1::uuid[]) AND owner = $2',
                        list(uids),
                        client_id,
                    )
                except Exception:
                    logger.exception('heartbeat flush failed')

    async def get(
        self,
        client: ClientInfo,
        uid: EntityId,
        *,
        timeout: float | None = None,
    ) -> Message[Any]:
        """Get the next message, waiting up to `timeout` seconds."""
        key = str(uid.uid)
        event = asyncio.Event()
        # Register before the first claim so a NOTIFY can't slip between them.
        self._waiters[key] = event
        loop = asyncio.get_running_loop()
        deadline = None if timeout is None else loop.time() + timeout
        try:
            while True:
                event.clear()
                row = await self.pool.fetchrow(
                    CLAIM_TRACKED_SQL if self.track_requests else CLAIM_SQL,
                    uid.uid,
                    client.client_id,
                )
                if row is None:
                    raise BadEntityIdError(uid)
                self._check_owner(client, row['owner'])
                if row['status'] == TERMINATED:
                    raise MailboxTerminatedError(uid)
                if row['body'] is not None:
                    return Message.model_deserialize(row['body'])
                remaining = (
                    None if deadline is None else deadline - loop.time()
                )
                if remaining is not None and remaining <= 0:
                    raise TimeoutError(
                        f'No message for {uid} after {timeout} s.',
                    )
                try:
                    await asyncio.wait_for(event.wait(), remaining)
                except TimeoutError:
                    raise TimeoutError(
                        f'No message for {uid} after {timeout} s.',
                    ) from None
        finally:
            if self._waiters.get(key) is event:
                del self._waiters[key]

    async def put(self, client: ClientInfo, message: Message[Any]) -> None:
        """Put a message in a mailbox."""
        serialized = message.model_serialize()
        if len(serialized) > self.message_size_limit:
            raise MessageTooLargeError(
                len(serialized),
                self.message_size_limit,
            )
        is_request = message.is_request()
        args = [
            message.dest.uid,
            serialized,
            client.client_id,
            is_request,
            message.tag,
            message.header.model_dump_json() if is_request else '',
            message.src.uid,
        ]
        if self.track_requests:
            kind = _body_field(message, 'kind')
            args += [
                _body_field(message, 'action') or kind or 'unknown',
                not is_request and kind not in _OK_RESPONSES,
            ]
        row = await self.pool.fetchrow(
            PUT_TRACKED_SQL if self.track_requests else PUT_SQL,
            *args,
        )
        if row is None:
            raise BadEntityIdError(message.dest)
        self._check_owner(client, row['owner'])
        if row['status'] == TERMINATED:
            raise MailboxTerminatedError(message.dest)

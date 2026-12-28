"""Deadlines: keys that come due on Redis TIME and reach one claimer at a time."""

import asyncio
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import timedelta
from typing import NoReturn, Protocol, cast

from logline import FailedRuns, StepTimer, unit_trace

from tandem.client import Client
from tandem.errors import Backoff, StoreError, failure_reason
from tandem.keeping import loop_time
from tandem.keys import DeadlineKeys, deadline_keys
from tandem.script import ScriptFamily, fresh_token
from tandem.spans import checked_span, milliseconds

logger: logging.Logger = logging.getLogger(__name__)

_BATCH = 8  # keys claimed at once, so a claim does not run out while its batch waits
_CLAIM_EXTENSIONS_PER_CLAIM = 3

_KEYS = "local keys = {due = KEYS[1], claimed = KEYS[2], claim = KEYS[3]}\n"


def _key_names(keys: DeadlineKeys) -> list[str]:
    return [keys.due, keys.claimed, keys.claim]


_SET = _KEYS + "tandem.deadline_set(keys, ARGV[1], ARGV[2])"

_ARM = _KEYS + "return tandem.deadline_arm(keys, ARGV[1], ARGV[2])"

# ARGV: key, token, the next due in ms. The token is checked as `_DONE` checks it; `deadline_set`
# then ends the claim and arms the key in the same script, so the key is never absent.
_RECUR = (
    _KEYS
    + """
if redis.call('HGET', keys.claim, ARGV[1]) ~= ARGV[2] then
  return 0
end
tandem.deadline_set(keys, ARGV[1], ARGV[3])
return 1
"""
)

_CANCEL = _KEYS + "return tandem.deadline_cancel(keys, ARGV[1])"

# ARGV: the most to claim, the claim's length in ms, then one fresh token per possible claim. Due
# keys come first, then claims that expired; each moves into the claimed ZSET under its new token.
_CLAIM_DUE = (
    _KEYS
    + """
local limit = tonumber(ARGV[1])
local now_ms = tandem.now_ms()
local expires_ms = now_ms + tonumber(ARGV[2])
local issued = 0
local reply = {}
local function claim(key)
  issued = issued + 1
  local token = ARGV[2 + issued]
  redis.call('ZREM', keys.due, key)
  redis.call('ZADD', keys.claimed, expires_ms, key)
  redis.call('HSET', keys.claim, key, token)
  reply[#reply + 1] = key
  reply[#reply + 1] = token
end
for _, key in ipairs(redis.call('ZRANGEBYSCORE', keys.due, '-inf', now_ms, 'LIMIT', 0, limit)) do
  claim(key)
end
if issued < limit then
  local room = limit - issued
  local expired = redis.call('ZRANGEBYSCORE', keys.claimed, '-inf', now_ms, 'LIMIT', 0, room)
  for _, key in ipairs(expired) do
    claim(key)
  end
end
return reply
"""
)

# ARGV: key, token, the claim's length in ms. A claim holds while its token is current and has not
# expired.
_EXTEND = (
    _KEYS
    + """
local claim_until_ms = redis.call('ZSCORE', keys.claimed, ARGV[1])
local now_ms = tandem.now_ms()
if redis.call('HGET', keys.claim, ARGV[1]) ~= ARGV[2] or not claim_until_ms
    or tonumber(claim_until_ms) <= now_ms then
  return 0
end
redis.call('ZADD', keys.claimed, now_ms + tonumber(ARGV[3]), ARGV[1])
return 1
"""
)

_DONE = (
    _KEYS
    + """
if redis.call('HGET', keys.claim, ARGV[1]) ~= ARGV[2] then
  return 0
end
redis.call('ZREM', keys.claimed, ARGV[1])
redis.call('HDEL', keys.claim, ARGV[1])
return 1
"""
)


@dataclass(frozen=True)
class Due:
    key: str
    claim: str  # fresh random token of this claim


class DeadlineQueue:
    """The deadline transitions over any three keys; `Deadlines` names them by `kind`, `Leases`
    uses them for its lapse queue."""

    def __init__(
        self,
        redis: Client,
        keys: DeadlineKeys,
        claim_for: timedelta,
        report_dropped: Callable[[int], None],
    ) -> None:
        """`report_dropped` writes the owner's line for the number of keys one claim dropped."""
        self._keys = keys
        self._report_dropped = report_dropped
        self._claim_for = checked_span(claim_for, argument="claim_for")
        self._scripts = ScriptFamily(redis, _key_names(keys))

    @property
    def claim_for(self) -> timedelta:
        """How long a claim holds, which the serving loop reads for its extensions."""
        return self._claim_for

    @property
    def keys(self) -> DeadlineKeys:
        """The three key names, for a caller's script that runs `LUA_KIT`'s transitions on them."""
        return self._keys

    async def set(self, key: str, due_in: timedelta) -> None:
        """Make `key` come due `due_in` from now on Redis TIME; a claim on `key` is invalidated."""
        await self._scripts.run(_SET, key, milliseconds(due_in))

    async def arm(self, key: str, due_in: timedelta) -> bool:
        """Make `key` come due `due_in` from now on Redis TIME only when it neither waits nor is
        claimed; True when this call's script armed it. A retry cannot tell a replay from a new
        call."""
        return await self._scripts.run(_ARM, key, milliseconds(due_in)) == 1

    async def recur(self, due: Due, due_in: timedelta) -> bool:
        """Finish the claim and make its key come due `due_in` from now in one step; False, with
        nothing changed, once the claim's token is gone."""
        reply = await self._scripts.run(_RECUR, due.key, due.claim, milliseconds(due_in))
        return reply == 1

    async def cancel(self, key: str) -> bool:
        """Remove `key`, waiting or claimed; True when there was something to remove."""
        return await self._scripts.run(_CANCEL, key) == 1

    async def claim_due(self, *, limit: int) -> list[Due]:
        """Claim up to `limit` due keys or keys whose claim expired, each under a fresh token.

        A claimed key that is no text in the client's encoding is dropped as `done` drops it, and
        the claim is made again while it found only such keys: an empty list means nothing was due.
        """
        if limit < 1:
            raise ValueError(f"limit must be at least 1, got {limit!r}")
        while True:
            claimed = await self._claim(limit)
            readable: list[Due] = []
            unreadable: list[tuple[bytes | str, str]] = []
            for raw_key, token in claimed:
                key = self._scripts.readable_text(raw_key)
                if key is None:
                    unreadable.append((raw_key, token))
                else:
                    readable.append(Due(key=key, claim=token))
            await self._drop(unreadable)
            if readable or not claimed:
                return readable

    async def _claim(self, limit: int) -> list[tuple[bytes | str, str]]:
        """One claim: each key as Redis holds it, with the claim's token."""
        tokens = [fresh_token() for _ in range(limit)]
        reply = cast(
            list[bytes | str],
            await self._scripts.run(_CLAIM_DUE, limit, milliseconds(self._claim_for), *tokens),
        )
        return [
            (key, self._scripts.text(token))
            for key, token in zip(reply[::2], reply[1::2], strict=True)
        ]

    async def _drop(self, entries: list[tuple[bytes | str, str]]) -> None:
        """Finish the claim of each of `entries`, and report how many even when one fails."""
        dropped = 0
        try:
            for key, token in entries:
                await self._scripts.run(_DONE, key, token)
                dropped += 1
        finally:
            if dropped:
                self._report_dropped(dropped)

    async def extend(self, due: Due) -> bool:
        """Hold the claim for another `claim_for`; False once its token is gone or it expired."""
        reply = await self._scripts.run(_EXTEND, due.key, due.claim, milliseconds(self._claim_for))
        return reply == 1

    async def done(self, due: Due) -> bool:
        """Finish the claim; False once its token is gone."""
        return await self._scripts.run(_DONE, due.key, due.claim) == 1


class Deadlines(DeadlineQueue):
    def __init__(self, redis: Client, *, key_prefix: str, kind: str, claim_for: timedelta) -> None:
        """The deadlines of one `kind` in the app of `key_prefix`; a claim holds for `claim_for`.

        `key_prefix` and `kind` are each one segment (`checked_segment`); the claim's length must be
        positive.
        """
        super().__init__(redis, deadline_keys(key_prefix, kind), claim_for, self._log_dropped)
        self._kind = kind

    def _log_dropped(self, dropped: int) -> None:
        logger.warning(
            "deadline_entry.dropped",
            extra={"dropped_count": dropped, "deadline_kind": self._kind},
        )

    async def serve_due(
        self,
        handle: Callable[[Due], Awaitable[None]],
        *,
        every: timedelta,
        reconcile: Callable[[], Awaitable[None]] | None = None,
    ) -> NoReturn:
        """Hand every due key to `handle`, at least once, until cancelled.

        Each `every`, `reconcile` runs when given, where a host arms its keys, and the due keys are
        claimed in small batches until none is due. While `handle` runs its claim is extended every
        `claim_for / 3`; an extension that Redis fails is tried again at the next tick, one that it
        refuses stops and marks the claim lost, and `handle` keeps running, its line saying
        `claim_kept` false when the claim was lost or may have run out. A claim lost before its
        `handle` starts gets neither `handle` nor `done`. Any other exception from an extension ends
        the loop. `done` follows a `handle` that returns; one that ends the claim itself (`recur`,
        `done`, `cancel`) leaves that standing. One that raises is logged and its key returns when
        its claim runs out, unless it ended the claim first. An outage or a refusal of Redis, from
        `reconcile`, a claim or a `done`, is ridden out with a back-off; any other exception from
        `reconcile` ends the loop. Cancelling the loop cancels the running `handle` and leaves its
        claim to run out.
        """
        await serve_queue(
            self,
            handle,
            every=every,
            before_claim=reconcile,
            lines=_DeadlineLines(self._kind),
        )


class ServingLines(Protocol):
    """What a serving loop writes: each owner names its own events, which logline's check reads as
    literals. Each owner derives the fields that identify a `Due` from it."""

    def round_counts(self, claimed: int, failed: int) -> dict[str, int]: ...

    def round_timer(self) -> StepTimer: ...

    def handling_timer(self, due: Due, /) -> StepTimer: ...

    def handler_failed(self, due: Due, error: Exception, /) -> None: ...


class _DeadlineLines:
    def __init__(self, kind: str) -> None:
        self._kind = kind

    def round_counts(self, claimed: int, failed: int) -> dict[str, int]:
        return {"deadline_count": claimed, "failed_count": failed}

    def round_timer(self) -> StepTimer:
        return self._step("deadline_round.ended", **self.round_counts(0, 0))

    def handling_timer(self, _due: Due, /) -> StepTimer:
        return self._step("deadline_handling.ended")

    def handler_failed(self, _due: Due, error: Exception, /) -> None:
        logger.error(
            "deadline_handler.failed",
            extra={"error_type": type(error).__name__, **self._fields()},
            exc_info=error,
        )

    def _fields(self) -> dict[str, str]:
        return {"deadline_kind": self._kind}

    def _step(self, event: str, **fields: int) -> StepTimer:
        return StepTimer(event, logger, **self._fields(), **fields)


@dataclass
class _Claim:
    """What a handling knows of its claim: when it surely still runs, in loop time, which is just
    before the last claim or extension that succeeded plus `claim_for`; and whether an extension
    answered that it is gone. A refusal or an outage leaves the time as it is: a refusal changes
    nothing and an outage may have applied the extension."""

    surely_until: float
    lost: bool = False

    def report_unless_kept(self, timer: StepTimer) -> None:
        """Mark the handling's line when the claim was lost or may have run out by now."""
        if self.lost or loop_time() >= self.surely_until:
            timer.degraded()
            timer.add(claim_kept=False)


@dataclass
class _RoundTally:
    """What one round did, for its line."""

    claimed: int = 0
    failed: int = 0

    def end(self, timer: StepTimer, lines: ServingLines, *, cancelled: bool = False) -> None:
        timer.add(**lines.round_counts(self.claimed, self.failed))
        if cancelled:
            timer.end_cancelled()
        else:
            timer.end()


def _store_error_in(failure: BaseException) -> StoreError | None:
    """The `StoreError`, which names Redis, that `failure` is or chains or groups; else None."""
    unvisited, visited = [failure], set[int]()
    while unvisited:
        error = unvisited.pop()
        if isinstance(error, StoreError):
            return error
        if id(error) in visited:
            continue
        visited.add(id(error))
        unvisited.extend(link for link in (error.__cause__, error.__context__) if link is not None)
        if isinstance(error, BaseExceptionGroup):
            group = cast(BaseExceptionGroup[BaseException], error)
            unvisited.extend(group.exceptions)
    return None


async def serve_queue(
    queue: DeadlineQueue,
    handle: Callable[[Due], Awaitable[None]],
    *,
    every: timedelta,
    before_claim: Callable[[], Awaitable[None]] | None,
    lines: ServingLines,
) -> NoReturn:
    """Serve what comes due on `queue` until cancelled: the loop of `serve_due` and `serve_lapses`.

    Each round runs `before_claim`, then claims batches until none is due and hands each key to
    `handle`. A round fails when a `StoreError`, or an exception chaining one, leaves the
    `before_claim`, a claim or a `done`; the loop backs off and goes on. Any other exception that
    is not `handle`'s ends the loop.
    """
    pause = checked_span(every, argument="every").total_seconds()
    serving = _Serving(queue, handle, before_claim, lines)
    backoff = Backoff()
    while True:
        if await serving.round():
            await asyncio.sleep(backoff.next_delay())
            continue
        backoff.reset()
        await asyncio.sleep(pause)


class _Serving:
    def __init__(
        self,
        queue: DeadlineQueue,
        handle: Callable[[Due], Awaitable[None]],
        before_claim: Callable[[], Awaitable[None]] | None,
        lines: ServingLines,
    ) -> None:
        self._queue = queue
        self._handle = handle
        self._claim_seconds = queue.claim_for.total_seconds()
        self._before_claim = before_claim
        self._lines = lines
        self._failed_runs = FailedRuns()

    async def round(self) -> bool:
        """One round in a trace of its own; True when it failed on Redis.

        It writes a line when it claimed a key, when it is the first failed round of a run and when
        it ends such a run.
        """
        timer = self._lines.round_timer()
        tally = _RoundTally()
        with unit_trace(None):
            try:
                if self._before_claim is not None:
                    await self._before_claim()
                claims = await self._claim_batch()
                if not claims and not self._failed_runs.failing:
                    return False
                while claims:
                    await self._handle_batch(claims, tally)
                    claims = await self._claim_batch()
            except Exception as error:
                store_error = _store_error_in(error)
                if store_error is None:
                    raise
                if self._failed_runs.fail(timer, failure_reason(store_error)):
                    tally.end(timer, self._lines)
                return True
            except asyncio.CancelledError:
                if tally.claimed:
                    tally.end(timer, self._lines, cancelled=True)
                raise
            self._failed_runs.recover(timer)
            tally.end(timer, self._lines)
        return False

    async def _claim_batch(self) -> dict[Due, _Claim]:
        claimed_at = loop_time()
        batch = await self._queue.claim_due(limit=_BATCH)
        return {due: _Claim(surely_until=claimed_at + self._claim_seconds) for due in batch}

    async def _handle_batch(self, claims: dict[Due, _Claim], tally: _RoundTally) -> None:
        extender = asyncio.create_task(self._extend_while_pending(claims))
        handling = asyncio.create_task(self._handle_each(claims, tally))
        try:
            await asyncio.wait({extender, handling}, return_when=asyncio.FIRST_COMPLETED)
            if extender.done():
                extender.result()  # it only ends by raising: its failure ends the loop
            await handling
        finally:
            extender.cancel()
            handling.cancel()
            await asyncio.gather(extender, handling, return_exceptions=True)

    async def _handle_each(self, claims: dict[Due, _Claim], tally: _RoundTally) -> None:
        for due in tuple(claims):
            await self._handle_one(due, claims, tally)

    async def _handle_one(self, due: Due, claims: dict[Due, _Claim], tally: _RoundTally) -> None:
        tally.claimed += 1
        claim = claims[due]
        if claim.lost:
            # Whatever ended the claim owns the key now: no `handle`, no `done`, no line.
            del claims[due]
            return
        failure = None
        with unit_trace(None):
            try:
                async with self._lines.handling_timer(due) as timer:
                    try:
                        await self._handle(due)
                    except Exception:
                        claim.report_unless_kept(timer)
                        raise
                    claim.report_unless_kept(timer)
            except Exception as error:
                failure = error
                if _store_error_in(error) is None:
                    self._lines.handler_failed(due, error)
        del claims[due]
        if failure is not None:
            tally.failed += 1
            return
        await self._queue.done(due)

    async def _extend_while_pending(self, claims: dict[Due, _Claim]) -> None:
        while True:
            await asyncio.sleep(self._claim_seconds / _CLAIM_EXTENSIONS_PER_CLAIM)
            for due, claim in tuple(claims.items()):
                if not claim.lost:
                    await self._extend_claim(due, claim)

    async def _extend_claim(self, due: Due, claim: _Claim) -> None:
        """Extend the claim of `due`: a `StoreError` is tried again at the next tick, a refusal
        marks the claim lost."""
        extension_began_at = loop_time()
        try:
            extended = await self._queue.extend(due)
        except StoreError:
            return
        if extended:
            claim.surely_until = extension_began_at + self._claim_seconds
        else:
            claim.lost = True

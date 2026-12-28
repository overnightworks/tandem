"""Leases: a holder's claim to be alive, with a generation per start and a claim on each lapse."""

import asyncio
import contextlib
import functools
import logging
from collections.abc import AsyncGenerator, Awaitable, Callable, Collection
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from datetime import timedelta
from typing import NoReturn, cast

from logline import StepTimer

from tandem.client import Client
from tandem.deadlines import (
    DeadlineQueue,
    Due,
    serve_queue,
)
from tandem.errors import StoreError
from tandem.keeping import (
    Liveness,
    failure_fields,
    finished_despite_cancellation,
    reason_named,
    repeat_until_stopped,
)
from tandem.keys import DeadlineKeys, LeaseKeys, lapse_keys, lease_keys
from tandem.script import ScriptFamily, fresh_token
from tandem.spans import checked_every, checked_span, milliseconds, readable_span

logger: logging.Logger = logging.getLogger(__name__)

# Every script runs this first. ARGV[1] is `lasts` in ms. KEYS: epoch, expiry, generation, then the
# lapse queue's due, claimed and claim. A script that reads one holder reads it through
# `tandem.lease_state`, as a host's fence does; every read of the run is one instant, so a live
# lease has an expiry after `now_ms`. Only the range reads of every holder compare `now_ms`.
_PRELUDE = """
local keys = {epoch = KEYS[1], expiry = KEYS[2], generation = KEYS[3]}
local lapse = {due = KEYS[4], claimed = KEYS[5], claim = KEYS[6]}
local lasts_ms = tonumber(ARGV[1])
local now_ms = tandem.now_ms()
local settled = tandem.epoch_settled(keys.epoch, now_ms, lasts_ms)

-- The holder's lease state: {'live', generation, expires_ms}, {'unknown'} or nil.
local function state_of(holder)
  return tandem.lease_state(keys, holder, lasts_ms)
end

-- The expiry in ms of the holder's live lease, else false.
local function live_until(holder)
  local state = state_of(holder)
  if state and state[1] == 'live' then
    return state[3]
  end
  return false
end

-- The holder's generation leaves its HASH and enters the lapse queue, due now.
local function lapse_out(holder)
  local generation = redis.call('HGET', keys.generation, holder)
  if generation then
    tandem.deadline_set(lapse, generation .. ':' .. holder, 0)
    redis.call('HDEL', keys.generation, holder)
  end
end
"""


def _key_names(keys: LeaseKeys, lapse: DeadlineKeys) -> list[str]:
    return [keys.epoch, keys.expiry, keys.generation, lapse.due, lapse.claimed, lapse.claim]


# ARGV: holder, a fresh generation. Replies {1 when a lease started, its generation}.
_RENEW = (
    _PRELUDE
    + """
local holder = ARGV[2]
if live_until(holder) then
  redis.call('ZADD', keys.expiry, now_ms + lasts_ms, holder)
  return {0, redis.call('HGET', keys.generation, holder)}
end
lapse_out(holder)
redis.call('HSET', keys.generation, holder, ARGV[3])
redis.call('ZADD', keys.expiry, now_ms + lasts_ms, holder)
return {1, ARGV[3]}
"""
)

# ARGV: holder, generation. Only a live lease of that generation ends.
_END = (
    _PRELUDE
    + """
local holder = ARGV[2]
if redis.call('HGET', keys.generation, holder) ~= ARGV[3] or not live_until(holder) then
  return 0
end
redis.call('ZREM', keys.expiry, holder)
lapse_out(holder)
return 1
"""
)

# ARGV: holders. One reply per holder: {1, generation, ms left} alive, {2} unknown, {0} gone.
_STATE = (
    _PRELUDE
    + """
local reply = {}
for index = 2, #ARGV do
  local holder = ARGV[index]
  local state = state_of(holder)
  if not state then
    reply[#reply + 1] = {0}
  elseif state[1] == 'live' then
    reply[#reply + 1] = {1, state[2], state[3] - now_ms}
  else
    reply[#reply + 1] = {2}
  end
end
return reply
"""
)

# Replies 1 when settled, else 0, then every live holder.
_LIVE = (
    _PRELUDE
    + """
local reply = {settled and 1 or 0}
for _, holder in ipairs(redis.call('ZRANGEBYSCORE', keys.expiry, '(' .. now_ms, '+inf')) do
  reply[#reply + 1] = holder
end
return reply
"""
)

# A short script even after a mass expiry, as the batch of `locks.py`'s acquire: one Lua call
# blocks the Redis every app of the fleet shares for as long as it runs.
SWEEP_BATCH = 100

# ARGV: the most to move. Expired leases move into the lapse queue; replies with how many moved.
_SWEEP = (
    _PRELUDE
    + """
local expired = redis.call('ZRANGEBYSCORE', keys.expiry, '-inf', now_ms, 'LIMIT', 0, ARGV[2])
for _, holder in ipairs(expired) do
  redis.call('ZREM', keys.expiry, holder)
  lapse_out(holder)
end
return #expired
"""
)


_LIVENESS_OF_REPLY = {0: Liveness.GONE, 1: Liveness.ALIVE, 2: Liveness.UNKNOWN}


@dataclass(frozen=True)
class LeaseState:
    liveness: (
        Liveness  # ALIVE while the lease is live, GONE, UNKNOWN when a restart may have lost it
    )
    generation: str | None  # the lease's, while ALIVE and readable; it can end the lease
    remaining: timedelta | None  # until the lease expires, while ALIVE and it fits a timedelta


@dataclass(frozen=True)
class Renewal:
    started: bool  # a new lease began; False when a live one was extended
    generation: str  # random per start, to be compared by equality


@dataclass(frozen=True)
class Lapse:
    holder: str
    generation: str
    due: Due


@dataclass(frozen=True)
class Roster:
    holders: frozenset[str]
    settled: bool  # `lasts` have passed since the epoch: a missing holder is gone, not lost


def _lapse_of(due: Due) -> Lapse:
    # Split at the first ':' only: a generation holds none, a holder may.
    generation, _, holder = due.key.partition(":")
    return Lapse(holder=holder, generation=generation, due=due)


class _LapseLines:
    """The lines of `serve_lapses`; each names the lapse's holder."""

    def __init__(self, family: str) -> None:
        self._family = family

    def round_counts(self, claimed: int, failed: int) -> dict[str, int]:
        return {"lapse_count": claimed, "failed_count": failed}

    def round_timer(self) -> StepTimer:
        timer = _lease_step("lapse_round.ended", self._family)
        timer.add(**self.round_counts(0, 0))
        return timer

    def handling_timer(self, due: Due, /) -> StepTimer:
        return _lease_step("lapse_handling.ended", self._family, _lapse_of(due).holder)

    def handler_failed(self, due: Due, error: Exception, /) -> None:
        logger.error(
            "lapse_handler.failed",
            extra={
                "error_type": type(error).__name__,
                **_lease_fields(self._family, _lapse_of(due).holder),
            },
            exc_info=error,
        )


def _lease_fields(family: str, holder: str | None = None) -> dict[str, str]:
    """The fields of a lease line: the family, and the holder when the line is about one."""
    fields = {"lease_family": family}
    if holder is not None:
        fields["holder_id"] = holder
    return fields


def _lease_step(event: str, family: str, holder: str | None = None) -> StepTimer:
    timer = StepTimer(event, logger)
    timer.add(**_lease_fields(family, holder))
    return timer


def _mark_unreadable(timer: StepTimer, unreadable_count: int) -> None:
    """Make a read's line a warning when it met holders it could not read in full."""
    if unreadable_count:
        timer.degraded()
        timer.add(unreadable_count=unreadable_count)


@dataclass
class Hold:
    """What `Leases.kept` yields: the generation of the holder's current lease."""

    generation: str


class Leases:
    def __init__(
        self,
        redis: Client,
        *,
        key_prefix: str,
        family: str,
        lasts: timedelta,
        claim_for: timedelta,
    ) -> None:
        """The leases of one `family` in the app of `key_prefix`.

        A lease lasts `lasts` after its latest renewal; a claim on a lapse holds for `claim_for`.
        Every pod of a family passes the same two. `key_prefix` and `family` are each one segment
        (`checked_segment`); both spans must be positive.
        """
        self._family = family
        self._lasts = checked_span(lasts, argument="lasts")
        self._keys = lease_keys(key_prefix, family)
        self._lapses = DeadlineQueue(
            redis, lapse_keys(key_prefix, family), claim_for, self._log_dropped
        )
        self._scripts = ScriptFamily(
            redis, _key_names(self._keys, self._lapses.keys), milliseconds(lasts)
        )

    @property
    def keys(self) -> LeaseKeys:
        """The three keys of the family, for a host's script that runs `tandem.lease_state`."""
        return self._keys

    @property
    def lasts(self) -> timedelta:
        """How long a lease lasts, for the `lasts_ms` argument of `tandem.lease_state`."""
        return self._lasts

    async def renew(self, holder: str) -> Renewal:
        """Keep `holder`'s lease for another `lasts`, starting one under a new generation if none
        is live.

        `started` is True whenever the generation this call proposed is the live one afterwards, so
        a renewal that a reply lost under the client's `Retry` replayed still reads as the start it
        was.
        """
        async with _lease_step("lease_renewal.ended", self._family, holder):
            return await self._renew_untimed(holder)

    async def _renew_untimed(self, holder: str) -> Renewal:
        generation = fresh_token()
        started, current = cast(
            list[object],
            await self._scripts.run(_RENEW, holder, generation),
        )
        live_generation = self._scripts.text(current)
        return Renewal(
            started=started == 1 or live_generation == generation, generation=live_generation
        )

    async def end(self, holder: str, generation: str) -> bool:
        """End the live lease of `generation`, its lapse due now; else change nothing."""
        async with _lease_step("lease_end.ended", self._family, holder):
            return await self._end_untimed(holder, generation)

    async def _end_untimed(self, holder: str, generation: str) -> bool:
        reply = await self._scripts.run(_END, holder, generation)
        return reply == 1

    async def state(self, holders: Collection[str]) -> dict[str, LeaseState]:
        """The state of each of `holders`, read in one script; it renews and starts nothing.

        A holder is ALIVE with its generation and the time left, GONE, or UNKNOWN right after a
        Redis restart. A generation lets `end` the lease: an app keeps it to itself.
        """
        async with _lease_step("lease_state_read.ended", self._family) as timer:
            if not holders:
                return {}
            names = list(holders)
            reply = await self._scripts.run(_STATE, *names)
            states = {
                name: self._lease_state(cast(list[object], held))
                for name, held in zip(names, cast(list[object], reply), strict=True)
            }
            _mark_unreadable(
                timer,
                sum(
                    state.liveness is Liveness.ALIVE
                    and (state.generation is None or state.remaining is None)
                    for state in states.values()
                ),
            )
            return states

    async def live(self) -> Roster:
        """Every live holder, with whether the roster is complete (`settled`), in one read."""
        async with _lease_step("lease_roster_read.ended", self._family) as timer:
            reply = cast(list[object], await self._scripts.run(_LIVE))
            holders = [self._scripts.readable_text(holder) for holder in reply[1:]]
            _mark_unreadable(timer, holders.count(None))
        return Roster(
            holders=frozenset(holder for holder in holders if holder is not None),
            settled=reply[0] == 1,
        )

    def kept(self, holder: str, *, every: timedelta) -> AbstractAsyncContextManager[Hold]:
        """Hold `holder`'s lease for the block: renew now, then every `every`, and end it at exit.

        The first renewal completes before the block runs and raises `StoreError` out of the entry.
        A later failed renewal, an outage or a refusal, is retried after `every` and never ends the
        block; the first failure of a run is logged as a warning and the renewal that ends the run
        at info, with `failed_run_count`. At exit an in-flight renewal completes, then the current
        generation ends, even when the exit is cancelled; the cancellation then propagates. A
        `StoreError` of that end is logged and not raised, so the block ends as it ended, and a
        lease the end did not reach runs out by itself.
        """
        return self._kept(holder, checked_every(every, self._lasts))

    @contextlib.asynccontextmanager
    async def _kept(self, holder: str, every: timedelta) -> AsyncGenerator[Hold]:
        hold = Hold(generation=(await self.renew(holder)).generation)
        stopping = asyncio.Event()
        renewer = asyncio.create_task(
            self._renew_until(stopping, holder, every.total_seconds(), hold)
        )
        try:
            yield hold
        finally:
            with contextlib.suppress(StoreError):
                async with reason_named(_lease_step("lease_end.ended", self._family, holder)):
                    await finished_despite_cancellation(
                        asyncio.create_task(self._finish(stopping, renewer, holder, hold)),
                        functools.partial(self._log_end_failed, holder),
                    )

    async def _finish(
        self, stopping: asyncio.Event, renewer: asyncio.Task[None], holder: str, hold: Hold
    ) -> None:
        stopping.set()
        await renewer
        await self._end_untimed(holder, hold.generation)

    def _log_end_failed(self, holder: str, failure: BaseException) -> None:
        logger.error(
            "lease_end.failed",
            extra={**failure_fields(failure), **_lease_fields(self._family, holder)},
        )

    async def _renew_until(
        self, stopping: asyncio.Event, holder: str, every_seconds: float, hold: Hold
    ) -> None:
        async def renew() -> bool:
            hold.generation = (await self._renew_untimed(holder)).generation
            return True

        await repeat_until_stopped(
            stopping,
            every_seconds,
            renew,
            lambda: _lease_step("lease_keeping.ended", self._family, holder),
        )

    async def serve_lapses(
        self,
        handle: Callable[[Lapse], Awaitable[None]],
        *,
        every: timedelta,
    ) -> NoReturn:
        """Hand every lapse to `handle`, at least once, until cancelled.

        Each `every` the expired leases are swept into the lapse queue and the due lapses are
        claimed in small batches until none is due. While `handle` runs its claim is extended every
        `claim_for / 3`; an extension that Redis fails is tried again at the next tick, one that it
        refuses stops and marks the claim lost, and `handle` keeps running, its line saying
        `claim_kept` false when the claim was lost or may have run out. A claim lost before its
        `handle` starts gets neither `handle` nor `done`. Any other exception from an extension ends
        the loop. `done` follows a `handle` that returns; one that raises is logged and its lapse
        returns when its claim runs out. An outage or a refusal of Redis is ridden out with the
        back-off of the wake channel's following.
        """

        async def handle_due(due: Due) -> None:
            await handle(_lapse_of(due))

        await serve_queue(
            self._lapses,
            handle_due,
            every=every,
            before_claim=self._sweep_expired,
            lines=_LapseLines(self._family),
        )

    def _log_dropped(self, dropped: int) -> None:
        logger.warning(
            "lapse_entry.dropped",
            extra={"dropped_count": dropped, **_lease_fields(self._family)},
        )

    async def _sweep_expired(self) -> None:
        moved = SWEEP_BATCH
        while moved == SWEEP_BATCH:
            moved = cast(int, await self._scripts.run(_SWEEP, SWEEP_BATCH))

    def _lease_state(self, reply: list[object]) -> LeaseState:
        liveness = _LIVENESS_OF_REPLY[cast(int, reply[0])]
        if liveness is not Liveness.ALIVE:
            return LeaseState(liveness, None, None)
        _, generation, remaining_ms = reply
        return LeaseState(
            liveness,
            self._scripts.readable_text(generation),
            readable_span(cast(int, remaining_ms)),
        )

# tandem reference

The exact contract of tandem's public names, its Redis layout, its log events and the duties a host takes on.
The reader is the developer who wires a host in and has the [README](../README.md) at hand; the reasons
behind the design are in [ARCHITECTURE](ARCHITECTURE.md).

## API

### `WakeChannel(redis, *, key_prefix)`

Decided by the head.

The wake channel of one app on the host's `redis.asyncio.Redis` client.

- WAKE-1: `key_prefix` is one segment matching `[a-z0-9][a-z0-9-]*`; anything else raises `ValueError` naming `key_prefix`.

### `checked_segment(value, *, argument)`

Decided by the head.

- WAKE-2: The check `WakeChannel` applies to `key_prefix`: it returns `value` when it is one segment matching `[a-z0-9][a-z0-9-]*` and raises `ValueError` naming `argument` otherwise. A host that derives a prefix, such as `<prefix>-agents`, validates it with this before it builds a channel.

### `await channel.publish(address)`

Ruled by the operator.

- WAKE-3: One `PUBLISH` of `address`, the name of what changed and never its content, with a traceparent in the caller's trace, whose span under logline v1.9.0 or later is the publication step's (`wake_publication.ended`), so a receiving handler's lines hang under that step; none outside a trace.
- WAKE-4: It is sent under the host client's `Retry` like every other command on that client, so a publish whose reply was lost can reach Redis more than once and a wake can arrive twice.
- WAKE-5: A refusal such as `NOPERM` raises `StoreError` at once.
- WAKE-6: A lost request or reply raises it once the client's `Retry` gives up, and a publish is never queued.
- WAKE-7: That is a bounded time only with `retries >= 0` in the client's `Retry` and with `socket_timeout` and `socket_connect_timeout` set to a number: redis-py's default for each is none on 5.3 and 5 seconds on 8.2. A client that `Redis(host=..., port=...)` builds without `retry` has redis-py's own default, which on redis-py 8 sends up to 11 times; a client built with `Redis.from_url(...)` or from a connection pool without `retry` has the connection class's own `Retry(NoBackoff(), 0)`, one attempt, so a lost reply raises at once. tandem checks none of this and states no formula.

### `channel.following(*, on_resync, on_wake, on_failed, ready_within)`

Decided by the head.

An async context manager that follows the channel for the host on a pub/sub connection of its own.

- WAKE-8: Entering returns once Redis confirmed the subscription and `on_resync()` returned.
- WAKE-9: With no confirmation within `ready_within` it raises `StoreError(outage=True)`.
- WAKE-10: `ready_within` is a positive `timedelta`, required, with no default; anything else raises `ValueError`.
- WAKE-11: `on_resync()` is called at every confirmation, the first and after every reconnect: re-read everything the pod serves.
- WAKE-12: `on_wake(wake)` is called for every wake inside `unit_trace(wake.traceparent)`.
- WAKE-13: The handlers are synchronous and run one at a time, in the order Redis delivered.
- WAKE-14: A refusal or a handler exception before entry returns is raised out of the entry.
- WAKE-15: After it, either ends the following: tandem writes one `wake_follow.failed` line and calls `on_failed(error)` once.
- WAKE-16: An exception of `on_failed` is the host's own error and is raised out of the exit.
- WAKE-17: Leaving the context cancels the following and closes the subscription.
- WAKE-30: Waiting for the next event ends on no `socket_timeout` of the host's client, so a quiet channel keeps its subscription.

### `Wake(address, traceparent=None)`

Decided by the head.

A pod published `address` while it was in the trace `traceparent`; None when its sender had none.

- WAKE-18: It is the sender's value as received: tandem validates nothing, and logline's `unit_trace`, which `following` wraps the handler in, starts a new trace for a malformed one.

### `Deadlines(redis, *, key_prefix, kind, claim_for)`

Decided by the head.

The deadlines of one `kind` of one app.

- DEADLINE-1: `key_prefix` and `kind` are each one segment matching `[a-z0-9][a-z0-9-]*`, and `claim_for` is a positive `timedelta`, the length of a claim; anything else (a `claim_for` that is no `timedelta` included) raises `ValueError` naming the argument.
- DEADLINE-2: A deadline key is any string.

### `await deadlines.set(key, due_in)`

Decided by the head.

- DEADLINE-3: `key` comes due `due_in` after now on Redis `TIME` (a pod's clock is never read).
- DEADLINE-4: A `key` that already waits is re-armed; a `key` that a worker holds is re-armed too and the claim is void, so that worker's later `done` returns False and leaves the new deadline.

### `await deadlines.arm(key, due_in)`

Decided by the head.

- DEADLINE-13: A `key` that neither waits nor is claimed comes due `due_in` after now on Redis `TIME`, and `arm` returns True.
- DEADLINE-14: `arm` returns False and changes nothing for a `key` that waits, due or not, for a `key` a live claim holds (that holder's later `done` returns True), and for a `key` whose claim ran out and that nobody took over (the next `claim_due` takes it over).
- DEADLINE-15: Of concurrent `arm`s on one absent key, exactly one returns True.

### `await deadlines.recur(due, due_in)`

Decided by the head.

- DEADLINE-17: Finishes `due`'s claim and makes its key come due `due_in` after now on Redis `TIME`, in one step, only while `due`'s token is the key's current one (the check `done` makes); True then.
- DEADLINE-18: Once the token is gone (a takeover, a `set`, a `cancel`, a `done`, an earlier `recur`, a Redis restart) it returns False and changes nothing, so a new holder's claim stays and its `done` returns True.
- DEADLINE-19: A key `recur` re-arms is never absent between its run and its next due time, so a concurrent `arm` of another pod returns False.

### `await deadlines.cancel(key)`

Decided by the head.

- DEADLINE-5: Removes `key`, waiting or claimed, and voids its claim. True when there was something to remove.

### `await deadlines.claim_due(*, limit)`

Decided by the head.

- DEADLINE-6: Claims at most `limit` keys that are due, and then keys whose claim ran out, each under a fresh random 128-bit token, and returns them as `Due`s.
- DEADLINE-7: `limit` is at least 1, or it raises `ValueError` naming the argument.
- DEADLINE-31: A claimed key that is no text in the client's encoding is dropped: removed as `done` removes it, returned to nobody and not counted as claimed.
- DEADLINE-33: `claim_due` claims again while it found only such keys, so an empty list means nothing was due.
- DEADLINE-34: A removal that fails raises its `StoreError`; the claim's other keys stay claimed and return after `claim_for`.

### `await deadlines.extend(due)`

Decided by the head.

- DEADLINE-8: Holds the claim for another `claim_for`. False once its token is gone or the claim ran out.

### `await deadlines.done(due)`

Decided by the head.

- DEADLINE-9: Finishes the claim and removes the key. False once its token is gone.

### `await deadlines.serve_due(handle, *, every, reconcile=None)`

Decided by the head.

- DEADLINE-21: Runs until cancelled. Each `every` it runs `reconcile` when given, claims the due keys in small batches until none is due, and calls `await handle(due)` for each, so every due key reaches a handler at least once.
- DEADLINE-32: A key that `claim_due` drops (DEADLINE-31) gets no `handle`, and the due keys behind such keys are handled in the same round; only a writer that goes on adding them holds those back.
- DEADLINE-22: While `handle` runs its claim is extended every `claim_for / 3`; `handle` is never cancelled when its claim runs out; an exception that is no `StoreError` from an extension ends the loop.
- DEADLINE-23: `done` follows a `handle` that returns, and changes nothing when the handler ended the claim itself with `recur`, `done` or `cancel` (DEADLINE-9). A `handle` that raises is logged and gets no `done`: what it ended itself stays ended, otherwise its key returns to a worker when its claim runs out. So each use picks its failure rule: to retry, the handler raises without ending the claim; to move to the next tick, it catches its body's `Exception` and calls `recur` after a return and in the `except`, never in a `finally`, so a cancelled body is not recurred.
- DEADLINE-24: Each `handle` runs in a trace of its own, which ends with it.
- DEADLINE-25: An outage or a refusal of Redis out of a claim, a `done` or `reconcile` is ridden out with the back-off of the wake channel's following, and the loop ends only when cancelled (limit: LEASE-31).
- DEADLINE-26: `every` is a positive `timedelta`, or it raises `ValueError` naming `every`.
- DEADLINE-27: `reconcile` runs first in every round, inside the round's trace and failure handling: the host arms its keys there. A `StoreError` it raises, or one chained in its exception, fails the round like a failed claim; any other exception ends the loop and writes no tandem line, so a `reconcile` catches its own temporary failures (its own database, say).
- DEADLINE-28: Cancelling the loop cancels the running `handle`; the loop calls no `done` and ends no claim for it, so the claim runs out and another worker runs the key again, while a transition the handler made itself stands. Recurrence and Redis `TIME` stay the host's: tandem computes no `due_in`.
- DEADLINE-29: A failed extension is tried again at the next tick; a refused one stops and marks the claim lost, and the handling line says so with `claim_kept`.
- DEADLINE-30: A claim lost before its `handle` starts gets neither `handle` nor `done`: its key stays with whatever ended the claim.

### `deadlines.claim_for`

How long a claim holds, the `claim_for` the deadlines were built with.

### `Due(key, claim)`

One claim: the deadline's key and its token.

### `deadlines.keys`

Decided by the head.

- DEADLINE-10: The `DeadlineKeys` (`due`, `claimed`, `claim`), the three key names of the kind, for a caller's script that runs `LUA_KIT`'s transitions on them. A script gets them as `KEYS` in the order `due`, `claimed`, `claim` (`[keys.due, keys.claimed, keys.claim]`) and builds the `keys` table of `LUA_KIT` with `local keys = {due = KEYS[1], claimed = KEYS[2], claim = KEYS[3]}`.

### `Script(redis, source)`

Ruled by the operator.

A caller's Lua, run after `LUA_KIT`.

- SCRIPT-1: `await script.run(keys, args)` runs it by its SHA, loads it again after `NOSCRIPT` and returns Redis's raw reply.
- SCRIPT-2: Every Redis failure raises `StoreError`.
- SCRIPT-3: The host client's `Retry` governs a lost connection and can run the script again after a lost reply; tandem adds no retry. Redis does not roll a script back: a script that fails after a write keeps the write, so it checks before it writes.
- SCRIPT-4: `LUA_KIT` is prepended to `source`, so an error's line number is offset by the kit's lines, and a `#!lua` shebang cannot be used.

### `Leases(redis, *, key_prefix, family, lasts, claim_for)`

Decided by the head.

The leases of one `family` of one app. A lease lasts `lasts` after its latest renewal; a claim on a lapse holds for `claim_for`. A process the host trusts less than the app's other pods gets a `key_prefix` of its own for its leases and locks, never only a family ([Trust](ARCHITECTURE.md#5-crosscutting-concepts)).

- LEASE-1: `key_prefix` and `family` are each one segment matching `[a-z0-9][a-z0-9-]*`; anything else raises `ValueError` naming the argument.
- LEASE-2: `lasts` and `claim_for` are positive `timedelta`s; anything else raises `ValueError` naming the argument.
- LEASE-3: A holder is any string.

### `await leases.renew(holder)`

Ruled by the operator.

- LEASE-4: Keeps the lease of `holder` for another `lasts` on Redis `TIME` and returns a `Renewal`.
- LEASE-5: A lease that is not live (never started, ended, or expired) starts anew under a fresh random 128-bit generation with `started=True`; exactly one of several concurrent renewals sees it.
- LEASE-22: `started` is True whenever the generation this renewal proposed is the live one afterwards, so a renewal that a reply lost under the client's `Retry` replayed still reads as the start it was.

### `await leases.end(holder, generation)`

Decided by the head.

- LEASE-6: Ends the live lease of `generation` at once and queues its lapse as due now. False, and nothing changes, when `generation` is not the holder's current one or the lease is no longer live.

### `await leases.state(holders)`

Ruled by the operator.

- LEASE-7: A `dict` from each holder to a `LeaseState(liveness, generation, remaining)`, read in one script that renews and starts nothing. ALIVE while its lease is live, with its `generation` and the `remaining` time.
- LEASE-8: Otherwise UNKNOWN until `lasts` have passed since the app's epoch, then GONE, and `generation` and `remaining` are None. The epoch is the Redis time of the first command of any pod after Redis lost its data, so a restart reads UNKNOWN, not GONE, for `lasts`; a host reconciles after the restart. A host that did not start the lease reads its generation here, for example to accept an add under the agent's current generation and later end only what that generation made on a `Lapse`.
- LEASE-9: An empty collection returns `{}` without a Redis call.

Decided by the head.

- LEASE-28: A holder that is ALIVE has `generation` None when its generation is missing or is no text in the client's encoding, and `remaining` None when the time left fits no `timedelta`, each on its own; only the expiry decides ALIVE.
- LEASE-31: A client that decodes responses (`decode_responses=True`) fails inside redis-py on an entry that is no text in its encoding: a read raises `UnicodeDecodeError` and a serving loop ends with it.
- LEASE-32: A bytes client with a lossy `encoding_errors` (`"replace"` or `"ignore"`) gets no drop: an unreadable key is returned mangled, `done` does not remove it, and a serving loop handles it again after every `claim_for`.

### `await leases.live()`

Ruled by the operator.

- LEASE-10: A `Roster(holders, settled)`, read in one script: every live holder, and whether `lasts` have passed since the epoch. A roster that is not `settled` may miss holders that a restart took.

Decided by the head.

- LEASE-29: A live holder that is no text in the client's encoding is left out of `holders`, and the rest are answered: a holder is a string (LEASE-3), so no host could name that one.

### `leases.kept(holder, *, every)`

Decided by the head.

- LEASE-11: An async context manager that renews `holder` once before the block runs, then every `every`, and ends the lease at exit.
- LEASE-12: It yields a `Hold` whose `generation` follows each renewal, so a holder that lapsed and started again shows the new one.
- LEASE-13: `every` is a positive `timedelta` below `lasts`, or it raises `ValueError` naming `every`.
- LEASE-14: A `StoreError` of the first renewal raises out of the entry; a failed later renewal is retried and never ends the block; a run of failed renewals, counted per `kept` block, is logged once, and its recovery too (LOG-8).
- LEASE-15: At exit an in-flight renewal completes, then the current generation is ended, shielded from cancellation. A `StoreError` of that end is logged and not raised.
- LEASE-27: A failed end never replaces how the block ended: its own exception or cancellation propagates, and a lease the end did not reach runs out by itself.

### `await leases.serve_lapses(handle, *, every)`

Decided by the head.

- LEASE-16: Runs until cancelled. Each `every` it sweeps expired leases into the lapse queue in bounded batches and claims the due lapses in small batches until none is due, and calls `await handle(lapse)` for each, at least once.
- LEASE-30: A due lapse whose holder or generation is no text in the client's encoding is dropped (DEADLINE-31) without a `handle`. The host's reconcile (duty 7) finds a readable holder lost so.
- LEASE-17: While `handle` runs its claim is extended every `claim_for / 3`; `handle` is never cancelled; an exception that is no `StoreError` from an extension ends the loop.
- LEASE-18: `done` follows a `handle` that returns; one that raises is logged and its lapse returns to a worker when its claim runs out.
- LEASE-19: Each `handle` runs in a trace of its own, which ends with it.
- LEASE-20: An outage or a refusal of Redis is ridden out with the back-off of the wake channel's following; `serve_lapses` ends only when cancelled (limit: LEASE-31).
- LEASE-24: The sweep moves expired leases into the lapse queue in bounded batches, again until one is short, so no script call blocks Redis for long however many leases expired together.
- LEASE-25: A failed extension is tried again at the next tick; a refused one stops and marks the claim lost, and the handling line says so with `claim_kept`.
- LEASE-26: A claim lost before its `handle` starts gets neither `handle` nor `done`: its lapse stays with whatever ended the claim.

### `leases.keys`, `leases.lasts`

Decided by the head.

- LEASE-23: The `LeaseKeys` (`epoch`, `expiry`, `generation`) and the `lasts` of the family, for a host's script that calls `tandem.lease_state`. A script gets the keys as `KEYS` in the order `epoch`, `expiry`, `generation` and builds the table with `local keys = {epoch = KEYS[1], expiry = KEYS[2], generation = KEYS[3]}`. The lapse queue's keys are not public.

### `Locks(redis, *, key_prefix, family, lasts)`

Decided by the head.

The locks of one `family` of one app. A lock lasts `lasts` after its latest start or extension.

- LOCK-1: `key_prefix` and `family` are each one segment matching `[a-z0-9][a-z0-9-]*`, and `lasts` is a positive `timedelta`; anything else raises `ValueError` naming the argument.
- LOCK-2: A name is any string.

### `await locks.acquire(name)`

Ruled by the operator.

- LOCK-3: Starts the lock on `name` under a fresh random 128-bit generation and returns it, or returns None when a live lock holds `name`, the holder asking again included: a lock is not re-entrant, and `acquire` never extends one.
- LOCK-4: After a Redis restart it returns None until `lasts` have passed since the app's epoch. None therefore means "not yours yet": it answers a live holder and the `lasts` after a restart alike, so a host retries later or gives up and never reads None as a fault.
- LOCK-10: A reply lost under the client's `Retry` replays `acquire` to the same generation.

### `await locks.extend(name, generation)`

Ruled by the operator.

- LOCK-5: Keeps the live lock of `generation` for another `lasts` on Redis `TIME`. False, and nothing changes, for an absent, foreign or expired generation, even when nobody took the name since.

### `await locks.release(name, generation)`

Ruled by the operator.

- LOCK-6: Ends the live lock of `generation` at once; the next `acquire` gets a new generation. False, and nothing changes, for any other generation.
- LOCK-7: tandem has no release without the generation: a crashed holder's lock runs out after `lasts`.
- LOCK-11: A reply lost under the client's `Retry` replays a `release` that succeeded as False.

### `locks.held(name, generation, *, every, cancel_on_loss=True)`

Decided by the head.

- LOCK-12: An async context manager that extends the lock of `generation` once before the block runs, then every `every`, and releases it at exit unless it was lost.
- LOCK-13: `every` is a positive `timedelta` below `lasts`, or the call raises `ValueError` naming `every`.
- LOCK-14: A False from the first extension raises `LockLost` and a `StoreError` raises out of the entry; the block does not run and nothing is released, so a generation that a raised entry leaves runs out after `lasts` (LOCK-7).
- LOCK-15: A failed later extension, an outage or a refusal, is retried after `every`; the block ends only at the run-out, `lasts` after the start of the last success (LOCK-16). A failed run is logged once, with its recovery (LOG-33).
- LOCK-16: The loss is the first later extension that returns False or the run-out, whichever comes first (LOG-34): extending stops and the exit releases nothing.
- LOCK-17: At exit an extension in flight completes, or is cut off at the run-out, which is then the loss; the lock is released unless lost, and a `StoreError` of that release is not raised.
- LOCK-23: That wait and that release are shielded from cancellation: a cancellation during either step is held until both end, then propagates.
- LOCK-24: A failed release never replaces how the block ended: its own exception or cancellation, `LockLost` and LOCK-21's `RuntimeError` propagate, and a lock it did not reach runs out by itself.
- LOCK-18: With `cancel_on_loss`, a loss cancels the task that entered the block, again every `every` until the block ends, because a cancel scope inside the block can absorb one.
- LOCK-19: The exit withdraws each cancel it delivered and, when they ended the block, raises `LockLost` instead of `CancelledError`, as `asyncio.timeout` raises `TimeoutError`.
- LOCK-20: A block that ended before a loss's cancel ended it exits as it ended, and the host's own cancellation still propagates.
- LOCK-21: With `cancel_on_loss`, entry and exit must run in one task, or the exit raises `RuntimeError` once it has stopped the keeper and released the lock unless it was lost.
- LOCK-22: With `cancel_on_loss=False` the keeper touches no task: the block runs on, told only by the line, and fences its work itself (duty 9); entry and exit may run in different tasks.

### `await locks.state(name)`

Ruled by the operator.

- LOCK-8: A `LockState(liveness, generation, remaining)`, read in one script. ALIVE while held, with the holder's `generation` and the `remaining` time; GONE when free; UNKNOWN until `lasts` have passed since the epoch when Redis may have lost the lock.

Decided by the head.

- LOCK-25: A lock that is ALIVE has `generation` None when its generation is missing or is no text in the client's encoding, and `remaining` None when the time left fits no `timedelta`, each on its own; only the expiry decides ALIVE.

### `locks.keys`, `locks.lasts`

Decided by the head.

- LOCK-9: The `LockKeys` (`epoch`, `expiry`, `generation`) and the `lasts` of the family, for a host's script that calls `tandem.lock_state`. A script gets the keys as `KEYS` in the order `epoch`, `expiry`, `generation` and builds the table with `local keys = {epoch = KEYS[1], expiry = KEYS[2], generation = KEYS[3]}`.

### `Slots(redis, *, key_prefix, family, lasts)`

Decided by the head.

The counted holds of one `family` of one app. A hold lasts `lasts` after its take.

- SLOT-1: `key_prefix` and `family` are each one segment matching `[a-z0-9][a-z0-9-]*`, and `lasts` is a positive `timedelta`; anything else raises `ValueError` naming the argument.
- SLOT-2: A pool is any string.

### `await slots.take(limits)`

Ruled by the operator.

`limits` maps a pool to its cap.

- SLOT-3: Holds one slot in every pool of `limits`, or in none, in one script, and returns the token; returns None when any pool already has its cap of live holds. It never waits, and it costs O(live holds of the family): a pool that every take includes is bounded by its cap, and nothing bounds a family whose takes name pools that other takes leave out.
- SLOT-9: A hold lasts the `lasts` of the pod that took it, so a pod with a shorter `lasts` drops no other pod's hold.
- SLOT-4: An empty mapping, or a cap that is not an `int`, is a `bool` or is negative, raises `ValueError` naming `limits`.
- SLOT-5: A cap of 0 refuses every take. The token is opaque: the host keeps it and passes it back to `release` unchanged, and its form is no contract. It embeds the pools, so the host treats it like them and never logs it.
- SLOT-6: A reply lost under the client's `Retry` replays the take with the same random part, which returns the same token, so the hold counts once. A take that raised `StoreError` may still have granted a hold, because the script may have run and only the reply been lost; the hold then occupies its slots until `lasts` runs out, so the host treats the take as refused and does not retry it in a loop that would fill the pool.

### `await slots.release(token)`

Decided by the head.

- SLOT-7: Ends the hold of `token` in all its pools and returns True only when the hold was live. False, and nothing changes, for an unknown token; an expired token returns False and its entry is removed on the way.
- SLOT-8: A reply lost under the client's `Retry` replays a release that succeeded as False. There is no renewal and no count to read.

### `Renewal(started, generation)`

The result of `renew`.

### `Lapse(holder, generation, due)`

A lease that ended or expired, with the generation it had.

### `Roster(holders, settled)`

The result of `live`.

### `Hold(generation)`

What `kept` yields.

### `LockLost`

The exception of `held`, with no fields: its lock is not the block's any more, at the entry or at the exit of a block that a loss cancelled (LOCK-14, LOCK-19).

### `LeaseState(liveness, generation, remaining)`

The result of `leases.state` for one holder: `generation` and `remaining` are None unless ALIVE, and while ALIVE as LEASE-28 says.

### `LockState(liveness, generation, remaining)`

The result of `locks.state`: `generation` and `remaining` are None unless ALIVE, and while ALIVE as LOCK-25 says.

### `LeaseKeys`

The record `leases.keys` returns.

### `LockKeys`

The record `locks.keys` returns.

### `Liveness`

`ALIVE`, `GONE` or `UNKNOWN`, of a lease holder and of a lock name.

### `Client`

The type of the Redis client tandem takes, for a host's own parameter.

### `LUA_KIT`

Lua that defines the table `tandem`; `Script` prepends it. `keys` of the deadline functions below is a table with the fields `due`, `claimed` and `claim`, built from the script's `KEYS` as above; that of `lock_state` and `lease_state` has the fields `epoch`, `expiry` and `generation`.

### `milliseconds(span)`

Decided by the head.

- LUA-10: The `timedelta` span in whole milliseconds, rounded up, as an `int`: the form every `*_ms` argument of `LUA_KIT` takes. A positive span below one millisecond gives 1.

### `tandem.now_ms()`

Decided by the head.

- LUA-1: Redis `TIME` in milliseconds, read once per `EVAL` or `EVALSHA` of a script `LUA_KIT` begins, as Redis 7.2 and later do; not for a Redis Functions library, whose top-level code runs once at load.

### `tandem.epoch_settled(epoch_key, now_ms, lasts_ms)`

Ruled by the operator.

- LUA-2: Creates the app's epoch at `now_ms` when absent and returns true once `lasts_ms` have passed since it.

### `tandem.deadline_set(keys, key, due_in_ms)`

Decided by the head.

- LUA-3: The transition of `Deadlines.set`: the key waits for `due_in_ms` from now and its claim is void. Returns the due in ms.

### `tandem.deadline_arm(keys, key, due_in_ms)`

Decided by the head.

- LUA-8: The transition of `Deadlines.arm`: `deadline_set` only while `deadline_state` reads nil. Returns 1 when it armed, else 0.

### `tandem.deadline_cancel(keys, key)`

Decided by the head.

- LUA-4: The transition of `Deadlines.cancel`. Returns 1 or 0.

### `tandem.deadline_state(keys, key)`

Decided by the head.

- LUA-5: Reads without changing: `{'waiting', due_ms}` while the key waits, `{'claimed', claim_until_ms}` while a claim holds it, nil otherwise. A claim past its expiry that nobody took over still reads as claimed.

### `tandem.lock_state(keys, name, lasts_ms)`

Ruled by the operator.

- LUA-6: Reads a lock without changing it, apart from creating the epoch when absent. `keys` has the fields `epoch`, `expiry` and `generation` (`locks.keys`); `lasts_ms` is `locks.lasts` in ms. Returns `{'held', generation, expires_ms}` while a live lock holds `name`, `{'unknown'}` while it is absent and `lasts_ms` have not passed since the epoch, and nil when it is free. `if tandem.lock_state(...) then` therefore refuses unless the lock is free and settled, so a host's admit script reads the lock and writes its own state in one atomic step.

Decided by the head.

- LUA-11: While a lock is `'held'` or a lease `'live'` (LUA-9) and no generation is stored, the reply holds `false` in the generation's place.

### `tandem.lease_state(keys, holder, lasts_ms)`

Decided by the head.

- LUA-9: Reads a lease without changing it, apart from creating the epoch when absent. `keys` has the fields `epoch`, `expiry` and `generation` (`leases.keys`); `lasts_ms` is `leases.lasts` in ms. Returns `{'live', generation, expires_ms}` while `holder`'s lease is live (its expiry after Redis `TIME`), `{'unknown'}` while it is absent and `lasts_ms` have not passed since the epoch, and nil otherwise; a lease past its expiry reads so before any sweep. A fence writes only on `'live'` with its own generation, so every other reply refuses, whatever `lasts_ms` the host passes.

### `tandem.wake(channel, address, traceparent)`

Decided by the head.

- LUA-7: One `PUBLISH` of `address` inside the script, atomic with its writes; `channel` is `wake_channel(key_prefix)`. `traceparent` is optional: a Lua script cannot read the trace, so a host passes `current_traceparent()` from Python as an argument, and without it the wake carries none. Returns the number of subscribers reached.

### `wake_channel(key_prefix)`

Decided by the head.

- WAKE-19: The name of the wake channel, for `tandem.wake`.

### `DeadlineKeys`

The record `deadlines.keys` returns.

### `StoreError`

Decided by the head.

- STORE-1: Redis refused or timed out.
- STORE-2: The cause is chained.

### `tandem.testing.settle_epoch(redis, *, key_prefix)`

Decided by the head.

- TESTING-1: Test-only helper for a host's tests (`await`, with a `redis.asyncio.Redis`): sets the app's epoch so far in the past that every lease and lock family of `key_prefix` reads settled at once, with no knowledge of tandem's key layout. Production code that settles the epoch breaks the restart grace: after a Redis restart it reads GONE or free for what Redis lost, where it must read UNKNOWN until `lasts` have passed.

### `tandem.testing.FakeWakeBus()`

Decided by the head.

- TESTING-2: Test-only: the pods of one app in one test, without Redis. `bus.pod()` returns the `FakeWakeChannel` of one more pod; what any pod publishes reaches every pod that follows, the publisher's own included.

### `FakeWakeChannel`

Decided by the head.

- TESTING-3: Test-only: a pod's `publish(address)` and `following(*, on_resync, on_wake, on_failed, ready_within)` with the behaviour of `WakeChannel`'s (same code for `following`: the first confirmation, `ready_within`, the split of a failure before and after entry, the sender's trace, the order and the exit), proven by the same cells against real Redis. It logs no `wake_publication.ended`. It has no outage to ride out; the controls make it lose what Redis would.
- TESTING-4: `resync()` confirms the following again, as a reconnect does; `withhold_confirmation()` leaves a following unconfirmed until `resync()` is called while it is subscribed (a `resync()` before any following keeps the withholding), so its entry raises `StoreError(outage=True)` after `ready_within` and it hears no wake before the confirmation; `refuse()` ends every following with a refusal `StoreError`, and the next entry raises it. Production code must not use it.

### `FakeWakeChannel.fail_publishes(*errors)`

Decided by the head.

- TESTING-5: Test-only: each of the next publishes of that pod raises the next given `StoreError`, in order, and delivers nothing; a later call queues behind the errors not yet raised, and publishes deliver again once none is left.

### `FakeWakeChannel.hold_publishes()`

Decided by the head.

- TESTING-6: Test-only: returns a `PublishHold`; publishes of that pod made while it holds stay pending and deliver nothing, and `release()` lets them finish and deliver in the order they were made. A publish whose caller is cancelled while held delivers nothing. No timing is involved.

### `tandem.testing.aged_epoch(*, key_prefix, ran_for=None)`

Decided by the head.

- TESTING-7: Test-only: returns an `EpochSet(key, value)`, a `NamedTuple` that unpacks into `redis.set(*epoch)` on any client (sync, async or a fakeredis server), holding the app's epoch key and a value, with no knowledge of tandem's key layout. With `ran_for`, a positive `timedelta`, it dates the app's Redis as having run for `ran_for`: a lease or lock family whose `lasts` is at most `ran_for` reads settled, a longer one still reads UNKNOWN. With `None` it returns the value `settle_epoch` sets, which settles every family at once. A `ran_for` that is no positive `timedelta` raises `ValueError` naming `ran_for`. The value is on the test machine's clock, which matches Redis `TIME` only where Redis runs on that machine (a container on it, or fakeredis). Production code must not call it, as for `settle_epoch`.

Tandem's own tests run these operations on fakeredis as well as on a real Redis, so a host's tests may use fakeredis for them: a deadline's `arm`, `claim_due`, `recur`, `cancel` and `state`; a lease's `renew`, `state`, `end`, `kept`, `live`, `serve_lapses`, the expiry of a lease and the sweep of the generation record; a lock's `acquire`, `extend`, `release`, `state`, `held` and the expiry of a lock; a slot's `take` and `release`; the wake's `publish`, its delivery to another client, the `Resubscribed`-first ordering, one `publish` refused during an outage, and the separation of channels by prefix; and the refusal of a prefix, kind or `claim` that is no valid value at construction. TESTING-7 allows `aged_epoch` to date the epoch on a fakeredis server too. Only a real Redis proves `serve_due`, the expiry of a slot, a deadline's claim running out and its key taken over by another `claim_due`, or met by `set`, `arm` or a lost-reply claim, outages beyond one refused `publish`, restarts, crashes, the UNKNOWN a restart leaves because the epoch is gone, and what a real restart does to the epoch. Two cells run only on a real Redis, because fakeredis does not keep the timing they measure under heavy concurrency. LEASE-7, the atomicity of a lease state read racing renewals and ends of its holder: fakeredis answers each command without yielding to the event loop, so the readers' loop starves the writer and the bounded wait never gets to expire. LAYOUT-6, the pruning of the structures of lock names under 100 concurrent acquires: fakeredis can take longer to run them than the lease lasts, so part of the names outlast it.

## Redis layout and retries

Ruled by the operator.

LAYOUT-1, LAYOUT-3, LAYOUT-8, LAYOUT-12 and WAKE-19 name literal keys and channels that only `tandem.keys` writes. Tests cite all five and observe the keys and the channel through `tandem.keys`, so no test restates a literal, and the key-literal check keeps every other module from writing one.

- LAYOUT-1: The leases of a family live in `<key_prefix>:tandem:v1:l:<family>:expiry` and `...:generation`, its lapse
  queue in `...:l:<family>:lapse:{due,claimed,claim}` and the app's epoch in `<key_prefix>:tandem:v1:epoch`.
- LAYOUT-2: These keys are disjoint from the channel and the deadlines.
- LEASE-21: Only the expiry decides ALIVE: a lapse that a handler claimed
  reads GONE, or UNKNOWN until `lasts` have passed since the epoch, and a `renew` after it starts a new
  generation.

- LAYOUT-3: The locks of a family live in `<key_prefix>:tandem:v1:lock:<family>:expiry` (a ZSET scored by the expiry in
  ms) and `...:generation` (a HASH).
- LAYOUT-4: They share the app's epoch with the leases and are disjoint from every other
  structure.
- LAYOUT-5: A name is a ZSET member and a HASH field, never a key segment.
- LAYOUT-6: Each `acquire` removes a small
  batch of expired entries of its family, so names that are never acquired again leave over time.
- LAYOUT-7: A lock has
  no lapse queue: a crashed holder's lock expires after `lasts`, and what follows is the host's reapers'.

- LAYOUT-8: The slots of a family live in one ZSET, `<key_prefix>:tandem:v1:slot:<family>:holders`, scored by each hold's
  expiry in ms; a hold's member is the JSON of its token's random part followed by its pools.
- LAYOUT-9: A pool is never a
  key segment.
- LAYOUT-10: Every `take` removes the expired members of its family, and each granted take and each release sets the key's expiry to
  that of its latest hold, so the key is gone once every hold has expired.
- LAYOUT-11: Slots read and write no epoch, so after a Redis restart takes are granted at once and a cap can be exceeded by the lost holds for at most `lasts`. A host that moves an existing limiter onto `Slots` counts in two places while old and new pods run side by side, so each cap can be reached twice over for that deploy window; a change of `family` or `key_prefix` does the same.

- WAKE-20: The channel is `<key_prefix>:tandem:v2:wake`: one channel per key prefix, so every pod that follows the
  same channel uses the same `key_prefix`.
- WAKE-21: An app may run several `WakeChannel`s on one Redis under distinct
  prefixes, for example `skat` and `skat-agents`.
- WAKE-22: Pods whose channels carry different version segments never
  hear each other, so a host restarts all its pods at once when a release raises the segment, and a rollback
  across it goes back for all pods at once as well.

- WAKE-23: The wake payload is one frame: the decimal byte length of the traceparent, a colon, the traceparent's bytes
  and the address's bytes, with no end marker, so any address survives byte for byte, `12:orders` and a colon
  included; a length of 0 is a wake with no trace.
- WAKE-24: `WakeChannel.publish` and the Lua `tandem.wake` write the
  same bytes.
- WAKE-25: The reader accepts a length of 1 to 9 digits that fits the payload and whose two parts are
  UTF-8 and skips anything else as `malformed_frame`; the traceparent reaches the host as received.

- WAKE-26: `following` hides no reconnect. When the connection breaks, redis-py reconnects inside the retry budget of
  the host's client, or tandem backs off (0.5 s doubling to 5 s, with no attempt limit), subscribes again and
  carries on; either way the next call is `on_resync`, before any wake it covers.
- WAKE-27: Only a command Redis
  refuses outright, such as a subscribe the ACL denies or credentials Redis rejects, ends the following with
  `StoreError`, raised out of the entry or, once entered, handed to `on_failed`.
- WAKE-28: A payload that is no valid UTF-8, or no frame of tandem's, is skipped with a
  `wake_payload.skipped` warning that names its length, never its content; the next valid wake arrives as before.
- WAKE-29: A client that decodes responses
  (`decode_responses=True`) fails inside redis-py on a payload that is no valid UTF-8, so tandem subscribes
  again and an `on_resync` call precedes the next wake; a readable payload that is no frame is skipped on the
  existing subscription, without one.

- LAYOUT-12: The deadlines of a kind live in `<key_prefix>:tandem:v1:d:<kind>:due`, `...:claimed` and `...:claim`.
- LAYOUT-13: These keys are disjoint from the channel and from every other kind.
- DEADLINE-11: A claim whose
  reply is lost to a retry of the host's client expires after `claim_for` and then reaches a worker again.
- DEADLINE-12: A `set` or `cancel` that the client's `Retry` runs again cannot tell a replay from a new operation: if another pod re-armed the key in between, a replayed `cancel` removes the new deadline and a replayed `set` overwrites its due time or invalidates its claim.
- DEADLINE-16: An `arm` that the client's `Retry` runs again cannot tell a replay from a new operation either, and its bool means "this call's script armed". When its first attempt armed the key, the replay returns False and the key waits at the first attempt's due time. When the key was claimed and done in between, the replay arms it again and the due time runs again under the host's fence (duty 2); when it was cancelled in between, the replay brings back a key the host cancelled, which the host's fence refuses the same way.
- DEADLINE-20: A `recur` that the client's `Retry` runs again after its first attempt succeeded finds its token gone, returns False and leaves the key waiting at the first attempt's due time. False from `recur` means this call changed nothing: the key then waits (a replay, a `set`), is held by another claim (a takeover) or is absent (a `cancel`, a `done`, a Redis restart, which duty 3's reconcile `arm` repairs). A `recur` that raises `StoreError` leaves the claim's end uncertain, so the due time may run again after `claim_for` under the host's fence, as a raised `done` does.

## What tandem logs

### Ruled log sentences

Ruled by the operator.

- LOG-1: Every line goes through the standard-library logger `tandem.<module>` as logline's event contract defines
  it (README of logline, "Fleet standard"): the message is the literal event, the fields are `extra=`. A host
  that called `logline.configure` gets the JSON line with its `trace_id`; a host with only a standard-library
  handler gets an ordinary record at its own level and handler, the fields kept.
- LOG-2: tandem calls neither
  `configure` nor structlog. The event names and fields below are public: a rename or a removed field is
  **Breaking**, an added field is not.

| ID | Event | Logger | Level | Fields |
|---|---|---|---|---|
| LOG-3 | `lease_renewal.ended`, `lease_end.ended` | `tandem.leases` | info; error when it failed | `outcome`, `duration_ms`, `lease_family`, `holder_id`; `error_type` when failed |
| LOG-7 | `wake_publication.ended` | `tandem.wake` | info; error when it failed | `outcome`, `duration_ms`; `error_type` when failed |
| LOG-11 | `lapse_round.ended`, one round of `serve_lapses` that claimed a lapse, or the first failure or the recovery of a run of failed rounds | `tandem.leases` | info; warning for the first failure of a run of failed rounds | `outcome`, `duration_ms`, `lease_family`, `lapse_count`, `failed_count`; `failed_run_count` on a recovery; `reason` (`outage` or `refused`) on a first failure |

- LOG-18: `outcome` is `ok`, `failed` or `cancelled`; a failed call raises `StoreError` after its line, and a
  `False` or `None` answer is `ok`.
- LOG-21: A holder is an id (see duty 12), so `holder_id` is the holder string.
- LOG-22: No line carries a generation, a lock's name, a lapse's
  key, a deadline key, a claim token, a wake payload, a traceparent or the text of a `StoreError`.
- LOG-24: The wake carries its sender's traceparent: `following` calls `on_wake` inside `unit_trace(wake.traceparent)`,
  so the handler's lines are in the sender's trace.
- LOG-26: A round that claims nothing writes no line, except the first failed round of a run of failed rounds (one at
  the start of `serve_lapses` or `serve_due` included) and the first working round after them, whose `failed_run_count`
  counts them; the run is per call. Each round runs in a trace of its own.

### The head's log sentences

Decided by the head.

| ID | Event | Logger | Level | Fields |
|---|---|---|---|---|
| LOG-4 | `lease_state_read.ended`, `lease_roster_read.ended` | `tandem.leases` | info; warning when it met a value that is missing or unreadable (LEASE-28, LEASE-29); error when it failed | `outcome`, `duration_ms`, `lease_family`; `error_type` when failed; `unreadable_count` with that warning, the holders it met so |
| LOG-5 | `lock_acquisition.ended`, `lock_extension.ended`, `lock_release.ended`, `lock_state_read.ended` | `tandem.locks` | info; error when it failed; a warning as LOG-42 and LOG-45 say | `outcome`, `duration_ms`, `lock_family`; `error_type` when failed; `reason` as LOG-40 says; `unreadable_count` as LOG-45 says |
| LOG-6 | `slot_take.ended`, `slot_release.ended` | `tandem.slots` | info; error when it failed | `outcome`, `duration_ms`, `slot_family`; `error_type` when failed. A None or False answer is `ok`; no line carries a pool or a token |
| LOG-8 | `lease_keeping.ended`, a background run of renewals of `kept` that fails: its first failed renewal, then the first renewal that succeeds after the run | `tandem.leases` | warning for the first failure, info for the recovery | `outcome`, `duration_ms`, `lease_family`, `holder_id`; `reason` (`outage` or `refused`) when failed; `failed_run_count` at the recovery, which counts the run; the run is per `kept` block |
| LOG-9 | `lease_end.failed`, the end at the exit of `kept` failed after a cancellation | `tandem.leases` | error | `error_type`, `lease_family`, `holder_id`; `reason` (`outage` or `refused`) when the failure is a `StoreError` |
| LOG-10 | `lapse_handling.ended`, one `handle` of `serve_lapses` | `tandem.leases` | info; warning when its claim was not kept; error when it failed | `outcome`, `duration_ms`, `lease_family`, `holder_id`; `error_type` when failed; `claim_kept` (false) when the claim was lost or may have run out before `handle` ended, so another worker may handle it too |
| LOG-14 | `wake_subscription.lost`, once per outage; its further attempts | `tandem.wake` | warning; debug | `reason` (`outage`), `error_type`, `failed_attempt_count` |
| LOG-15 | `wake_subscription.confirmed`, each `on_resync` call | `tandem.wake` | info | `failed_attempt_count` |
| LOG-16 | `wake_follow.failed`, the following ended after its entry because a handler raised or Redis refused | `tandem.wake` | error | `error_type` |
| LOG-17 | `wake_payload.skipped` | `tandem.wake` | warning | `reason` (`invalid_utf8` or `malformed_frame`), `payload_bytes` |
| LOG-25 | `lapse_handler.failed`, a `handle` that raised without a `StoreError` in its failure | `tandem.leases` | error, with the traceback | `error_type`, `lease_family`, `holder_id` |
| LOG-28 | `deadline_handling.ended`, one `handle` of `serve_due` | `tandem.deadlines` | info; warning when its claim was not kept; error when it failed | `outcome`, `duration_ms`, `deadline_kind`; `error_type` when failed; `claim_kept` (false) when the claim was lost or may have run out before `handle` ended, so another worker may handle it too |
| LOG-29 | `deadline_round.ended`, one round of `serve_due` that claimed a key, or the first failure or the recovery of a run of failed rounds | `tandem.deadlines` | info; warning for the first failure of a run of failed rounds | `outcome`, `duration_ms`, `deadline_kind`, `deadline_count`, `failed_count`; `failed_run_count` on a recovery; `reason` (`outage` or `refused`) on a first failure |
| LOG-30 | `deadline_handler.failed`, a `handle` that raised without a `StoreError` in its failure | `tandem.deadlines` | error, with the traceback | `error_type`, `deadline_kind` |
| LOG-33 | `lock_keeping.ended`, a background run of extensions of `held` that fails: its first failed extension, then the first extension that succeeds after the run | `tandem.locks` | warning for the first failure, info for the recovery | `outcome`, `duration_ms`, `lock_family`; `reason` (`outage` or `refused`) when failed; `failed_run_count` at the recovery, which counts the run; the run is per `held` block |
| LOG-34 | `lock.lost`, the first extension of `held` after its entry that returned False, or the run-out of its extensions (LOCK-15) | `tandem.locks` | warning | `lock_family` |
| LOG-35 | `lock_release.failed`, the release at the exit of `held` failed after a cancellation | `tandem.locks` | error | `error_type`, `lock_family`; `reason` (`outage` or `refused`) when the failure is a `StoreError` |
| LOG-43 | `lapse_entry.dropped`, once per claim that dropped lapses (LEASE-30), also when a later removal of that claim failed | `tandem.leases` | warning | `dropped_count`, `lease_family` |
| LOG-44 | `deadline_entry.dropped`, once per claim that dropped keys (DEADLINE-31), also when a later removal of that claim failed | `tandem.deadlines` | warning | `dropped_count`, `deadline_kind` |

- LOG-19: A `kept` writes `lease_renewal.ended` for its first renewal only: its
  background renewals write `lease_keeping.ended` only for the first failure of a run and its recovery.
- LOG-39: The end at the exit of `kept` writes `lease_end.ended` like a direct `end`; when a cancellation hides a
  failed end, `lease_end.failed` is its one error line.
- LOG-36: A `held` writes `lock_extension.ended` for its entry only: its background extensions write
  `lock_keeping.ended` only for the first failure of a run and its recovery, and `lock.lost` for a loss.
- LOG-41: The exit of `held` writes `lock_release.ended` like a direct `release`, except after a loss; when a
  cancellation hides a failed release, `lock_release.failed` is its one error line.
- LOG-42: That exit's `lock_release.ended` is a warning only when a cancellation before the release hides its failure;
  one during the release leaves the line at info with outcome `cancelled`.
- LOG-40: A cancellation that ended the block before the exit hides nothing. A failed exit's one error line carries
  `reason` (`outage` or `refused`) for a `StoreError`, as does the warning of LOG-42.
- LOG-38: A run of failed extensions of `held` that ends in a run-out writes no recovery line (LOG-33).
- LOG-20: A refusal that reaches the host as `StoreError` out of the entry of `following` writes no line:
  the host's layer logs it.
- LOG-23: A lapse or a due key is delivered at least once, so a replay writes a second `lapse_handling.ended` or `deadline_handling.ended`; a claim lost before its turn writes none.
- LOG-45: `lock_state_read.ended` is a warning with `unreadable_count` 1 when it met a missing or unreadable value (LOCK-25).
- LOG-37: `lapse_count` and `deadline_count` count the keys claimed in the round, one lost before its turn included and a dropped one (DEADLINE-31) not; `failed_count` counts the handlers that raised.
- LOG-27: Each `handle` runs inside its `lapse_handling.ended` or `deadline_handling.ended` step, so under logline
  v1.9.0 or later a step the handler opens names that step's span as its parent, and `lapse_handler.failed` or
  `deadline_handler.failed` shares the handling's `trace_id`.

## The host's duties

Redis pub/sub delivers a wake to the readers subscribed at that moment and keeps nothing. `following`
calls the host's re-read at each resync, holds the pod's start until the first one and carries each wake's trace.
What tandem cannot own is the host's own truth and the fence that refuses a stale effect in the host's own store.
Twelve duties remain: one for the wake, two for deadlines, five for leases, three for locks and one for logs:

1. **Give the client a `Retry`, so the re-read at `on_resync` survives a Redis restart and a failed `publish` ends.**
   The client is the host's own. After a restart it can still hold stale pooled connections, so the first
   command of that re-read fails with `ConnectionError` on a default `redis.asyncio` client. The client
   therefore carries a `Retry`, as in the quick start, with `retries >= 0` and `socket_timeout` and
   `socket_connect_timeout` set so that every command, `publish` included, ends in a bounded time. A failed `publish`
   leaves its delivery uncertain, so the host publishes the address again, which only causes a duplicate
   wake, or has its readers re-read on a period.
2. **Fence the effect of a claimed deadline with your own version, because only the host's store can refuse it.**
   A due key reaches a handler at least once and each key has at most one valid claim at a time, yet a
   handler that pauses past its claim runs beside the next worker after a takeover. The host checks and
   writes its effect against a version or generation of its own, in one atomic step of its own store, so the
   older handler's effect is refused.
3. **Reconcile the deadlines after a Redis restart, because what they guard is the host's durable state and only
   the host knows which to `arm` again.** On the platform's Redis (no persistence, `noeviction`, one replica) a
   data loss is a restart, which drops every connection, so `following` calls `on_resync` before any wake it
   covers (WAKE-26): tandem notices the loss, the host acts on it. A restart takes every pending deadline and
   every claim with it. The host derives the deadlines its durable state needs and `arm`s them at start, at
   `on_resync` and at its periodic idempotent reconcile, which stays. An `arm` leaves a key that waits or is
   claimed untouched (DEADLINE-14), so a reconcile neither moves a due time another pod has yet to claim nor
   voids a claim in flight; the host `set`s a key only when its own state moved that key's due time, and a
   `set` voids a live claim (DEADLINE-4). The `reconcile` of `serve_due` is where a host arms its keys each round
   (DEADLINE-27); what to arm stays the host's. A recurring key ends each run with `recur`, so it waits again before
   its claim ends. The limits: a `FLUSHALL` on an open subscription drops no connection, so no `on_resync`
   follows, and a host without a wake channel has no `on_resync` at all; the reconcile period alone repairs both.
4. **One `kept` per holder, because what "alive" means for a holder is the host's own meaning.** Several pods
   may renew one holder when "any of them is alive" is the intended meaning: `renew` is atomic, and the lease
   then cannot tell them apart. A `kept` ends the shared generation at its exit, so only one pod runs it.
5. **One `lasts` per family, kept once in configuration every pod of the family reads, because the span is the
   host's own truth.** Every write stamps its end as Redis time plus the writing pod's span, and every pod
   reads that stored end, so a live lease, lock or claim reads alike on every pod; a lease that several pods renew (duty 4)
   lasts by its latest renewal's span. The reading pod's own `lasts` decides only how long it reads an absent
   lease as UNKNOWN, and `Roster.settled` as False, after a Redis restart (`tandem.epoch_settled`; LEASE-8,
   LEASE-10), so a pod with a shorter `lasts` may read a lost lease GONE early by at most the difference,
   under the host's fence (duty 6).
6. **Fence a lease's effects with its generation, compared inside the host's own atomic write.** Only the
   host's store can refuse the stale effect; a generation is random and compared only by equality. A host
   whose store is the same Redis compares inside its own script with `tandem.lease_state` and writes only when
   it returns `'live'` with its generation, never with `leases.state` read beforehand: those are two steps.
7. **Reconcile after a Redis restart, because what a lease freed is the host's durable state and only the host
   knows what to free.** A restart takes every lease, lapse and claim with it: a lapse in flight is never
   delivered, and an absent lease reads UNKNOWN until `lasts` have passed since the app's epoch and then GONE
   (LEASE-8); `leases.live` returns a roster that is not `settled` for the same span (LEASE-10), and
   `locks.acquire` returns None (LOCK-4) and `locks.state` reads UNKNOWN (LOCK-8). tandem notices the loss
   through `on_resync` (WAKE-26); the host re-derives what it must free from its durable state at
   `on_resync` and at its periodic idempotent reconcile, and reads GONE as the signal that nobody renews. The
   limits are those of duty 3: a `FLUSHALL` on an open subscription and a host without a wake channel are
   repaired only by the reconcile period.
8. **Run `serve_lapses` on at least one pod of every lease family, independent of what that pod holds,
   because it is the family's sweeper.**
   `serve_lapses` sweeps the expired leases into the lapse queue and hands each lapse to a handler. Without it
   expired holders stay in the family's keys and its lapse queue grows. A family whose lapse must trigger
   something needs a serving pod that runs at all times and outlives its holders, because a sweeper tied to a
   hold handles no lapse once every holder has died. A family whose lapses have no effect runs `serve_lapses`
   with a `handle` that does nothing, and its own holder pods may serve it, if each serves as long as its
   process lives, whether or not it holds its lease: while none of them runs, expired leases and queued lapses
   wait for the next start, and the reads `state` and `live` do not depend on the sweep.
9. **Fence the work under a lock with its generation, because a lock can be lost under its holder:** `held` stops
   the block at a loss, or only tells a block that fences itself; a host that calls `extend` itself stops at its
   first `False` (LOCK-10, LOCK-11); work that went on after the loss is refused by the host's own store.
10. **Extend before `lasts` run out, with one `lasts` per family kept once in configuration every pod reads,
   because only the holder knows it still works.** `held` does it every `every`. A holder whose event loop
   stalls past `lasts` loses its lock to the next `acquire`. Every write stamps its end as Redis time plus the writing pod's span, and every pod reads
   that stored end, so a live lease, lock or claim reads alike on every pod. The reading pod's own `lasts` decides only how
   long it reads an absent lock as UNKNOWN after a Redis restart (`tandem.epoch_settled`; LOCK-4, LOCK-8),
   so a pod with a shorter `lasts` may read a lost lock free early by at most the difference, under the
   host's fence (duty 9).
11. **Read a lock the host's own script depends on with `tandem.lock_state`, never with `locks.state`, because
    that script is the host's own atomic step.** `locks.state` and the script that acts on it are two steps; a
    host that must refuse or write atomically with the lock calls `tandem.lock_state` inside that script. When
    it reserves by `acquire` and then reads its own state again, it releases the lock if that state says
    another claim came first.
12. **A holder is an id, never a name, an e-mail address or content, because the host decides what it
    names.** tandem writes the holder as `holder_id` in its lines, so a holder that names a person puts that
    person in the log.

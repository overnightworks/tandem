# tandem architecture

## 1. Context and Scope

tandem runs inside each pod of a host app, with no server or storage of its own; its one neighbour is the
Redis the host already uses, whose clock (`TIME`) stamps every deadline and lease. Host developers start at
the [README](../README.md) and the [reference](reference.md).

```mermaid
flowchart LR
    subgraph podA["Host process / Pod A"]
        hostA["Host app code"]
        tandemA["tandem (WakeChannel, Deadlines, Leases, Locks, Slots, Script)"]
        loglineA["logline (StepTimer, unit_trace, stdlib logging)"]
        hostA -- "API calls and host client" --> tandemA
        tandemA -- "events and trace spans" --> loglineA
    end
    subgraph podB["Host process / Pod B"]
        tandemB["tandem (following, serve_due, serve_lapses, held, kept)"]
        hostB["Host app code"]
        tandemB -- "callbacks and handoffs" --> hostB
    end
    redis[("Shared Redis (PUB/SUB, Lua scripts via LUA_KIT, TIME clock)")]
    tandemA -- "PUBLISH and EVALSHA" --> redis
    redis -- "SUBSCRIBE messages and replies" --> tandemB
    tandemB -- "SUBSCRIBE and EVALSHA" --> redis
```

*System context: how host pods use `tandem` against shared Redis and `logline` telemetry (derived from `pyproject.toml`, `src/tandem/__init__.py`, and `.importlinter`).*

Outside: the host, which owns its state, its Redis client (pool, retry, timeouts) and what an address means,
and Redis, which keeps no wake. tandem imports only `redis` and `logline`; an import contract keeps test
tools out of it.

## 2. Building Block View

```mermaid
flowchart TD
    subgraph L1["Top primitives (independent peers)"]
        locks["locks"]
        leases["leases"]
    end

    subgraph L2["Core primitives and test helpers"]
        deadlines["deadlines"]
        slots["slots"]
        testing["testing"]
    end

    subgraph L3["Shared loops and wake"]
        keeping["keeping"]
        wake["wake"]
    end

    subgraph L4["Lua runner"]
        script["script"]
    end

    subgraph L5["Redis error mapping"]
        redis_errors["redis_errors"]
    end

    subgraph L6["Foundation"]
        client["client"]
        errors["errors"]
        keys["keys"]
        lua["lua"]
        spans["spans"]
    end

    locks -. "independent" .- leases
    locks -. "forbidden" .- deadlines

    leases --> deadlines
    locks --> keeping
    locks --> script
    leases --> keeping
    leases --> script
    deadlines --> keeping
    deadlines --> script
    slots --> script
    testing --> wake

    keeping --> errors
    script --> client
    script --> lua
    script --> redis_errors
    wake --> client
    wake --> errors
    wake --> keys
    wake --> redis_errors
    wake --> spans
    redis_errors --> errors
```

*Module layers and import boundaries, enforced by `.importlinter`: imports run strictly downward. Modules also
import Foundation modules as needed; only `script` imports `lua`.*

- `wake`: `WakeChannel`, the payload's frame, and each `following`'s pub/sub connection and back-off loop
  with what a host would otherwise write around it: readiness, the bounded start, serialised handling and the
  sender's trace.
- `keeping`: what `kept` and `held` share (the repeated attempt with its failure and recovery lines, the
  shielded exit, `Liveness`) and the loop clock, which `deadlines` reads too. It has no logger: every line
  stays on its caller's.
- `deadlines`: `Deadlines`, `Due` and the serving loop over any deadline queue.
- `leases`: `Leases`, `kept` and the sweep. Its lapse queue is a `DeadlineQueue`, so a lapse is claimed,
  extended and finished like a deadline.
- `locks`: `Locks` and the keeper of `held`. It shares the app's epoch with `leases` and has no lapse queue.
- `slots`: `Slots`.
- `lua`: `LUA_KIT`, the one implementation of what tandem's classes and a host's script both run. `script`
  runs it, for a host (`Script`) and for the classes; `keys` owns every name tandem gives in Redis and the
  check of a prefix and a kind; `spans` the `timedelta` checks and conversions; `client` the client type.
- `redis_errors`: the one mapping of a redis-py failure onto `StoreError`. `errors`: `StoreError` and the
  back-off; it imports no `redis`.
- `testing`: helpers for a host's tests. Its in-memory wake channel shares `wake`'s base of `following`, so a
  host's tests run the real handler dispatch.

## 3. Runtime View

```mermaid
sequenceDiagram
    participant H as Host
    participant W as following()
    participant R as Redis
    H->>W: async with, ready_within
    W->>R: SUBSCRIBE channel
    R-->>W: subscribe confirmation
    W-->>H: on_resync(), the host re-reads everything
    W-->>H: the entry returns
    R-->>W: message
    W-->>H: on_wake(Wake) in the sender's trace
    R--xW: connection lost
    alt inside the client's retry budget
        W->>R: redis-py reconnects and subscribes again
    else beyond it
        W->>W: back off 0.5 s doubling to 5 s
        W->>R: SUBSCRIBE channel on a fresh connection
    end
    R-->>W: subscribe confirmation
    W-->>H: on_resync()
```

A deadline is waiting, claimed or absent, and every arrow is one Lua script:

```mermaid
stateDiagram-v2
    [*] --> Waiting: set (due ZSET)
    [*] --> Waiting: arm, key absent
    Waiting --> Waiting: set again
    Waiting --> Claimed: claim_due, due reached (new token)
    Claimed --> Claimed: extend, token current and unexpired
    Claimed --> Claimed: claim_due, claim expired (new token)
    Claimed --> Waiting: set (token void)
    Claimed --> Waiting: recur, token holds
    Claimed --> [*]: done, token current
    Waiting --> [*]: cancel
    Claimed --> [*]: cancel (token void)
```

Leases, locks and slots are expiry-scored ZSETs, and leases and locks keep their generation in a HASH beside
theirs; the [reference](reference.md#redis-layout-and-retries) names the keys. A lease or lock script that
reads one holder does so through `tandem.lease_state` or `tandem.lock_state`, as a host's fence does, so the
two cannot disagree about which generation is live.

## 4. Deployment View

A library in the host's environment, installed by a pinned git tag; nothing of tandem is deployed or run.

## 5. Crosscutting Concepts

**Trust.** The host, its Redis and the other pods of the app are trusted; Redis's own ACL decides who may
publish and subscribe. The channel carries addresses, never contents: whoever can publish can make every
pod re-read, and nothing more. A host gives a process it trusts less a `key_prefix` of its own, because every
lease and lock family of one prefix shares the epoch. On a client that does not decode responses, what such a
process writes there never ends a serving loop, and `live` and `state` answer it with nothing worse than
`StoreError`. It can still lie about its holders, keep or end their leases, drop their lapses, fill the
family, hold back its handling for as long as it keeps writing, and make every call on that prefix fail with
`StoreError`. No trusted process holds a lease, lock or slot there.

**Failure.** Every failure of Redis is a `StoreError` that says whether it was an outage or a refusal. The
serving loops ride out both and end only when cancelled. `kept` and `held` retry a failed background call,
`held` until `lasts` have passed since its last success, and a failed end or release never replaces how the
block ended: it is logged, not raised. `following` rides out an outage and ends on a refusal, as its
`on_failed` contract says. A returned `publish` says nothing of whether the wake arrived. The
[reference](reference.md#api) states each bound.

**Logging.** tandem writes literal events on standard-library loggers, and the host owns the process's
logging. A run of failed rounds or background calls costs at most two lines, its first failure and its
recovery, not one per round per pod. The [reference](reference.md#what-tandem-logs) lists the public events
and what no line carries.

**Proof strategy.** The tests run against a real Redis; the `backend` cells also run on fakeredis, and the
`following` cells also on the wake channel of `tandem.testing`, so a drift of that fake fails CI. The lowest
direct dependency floors run the same tests. An import contract keeps the `redis` adapter out of the core
(`errors`, `keeping`, `keys`, `lua`, `spans`), and adapter-bound test modules carry the `integration` mark.
Branch coverage is 100 %, measured over all tests. `AGENTS.md` names the commands and the rules for waits and
outages.

## 6. Constraints and reasons

- A `following` has a pub/sub connection of its own, because a subscribed connection cannot run other
  commands.
- `on_resync` runs at every `subscribe` confirmation, redis-py's own re-subscription inside the client's
  retry budget included, so tandem never changes the host's client settings, pool or `Retry`.
- `publish` is never queued, because a queued wake would outlive the state it describes. A duplicate from the
  client's `Retry` is harmless, because a wake names what changed, never its content.
- The channel's version segment is a contract between pods of different releases; the
  [reference](reference.md#redis-layout-and-retries) states the frame and what a change costs a host.
- With `cancel_on_loss`, `held` ends a lost block as `asyncio.timeout` ends a late one, so neither the
  host's cancellation nor an inner `asyncio.timeout` turns into something else.
- Every transition of a deadline, lease, lock or slot is one Lua script, and every time it stamps or compares
  is Redis `TIME`: no pod clock is involved and no transition interleaves with another.
- A deadline key, holder, lock name or pool is never a key segment, so a free-form value cannot reach a fixed
  key; a `kind` or `family` sits between a fixed token and a fixed suffix.
- Generations, claim tokens and the random part of a slot token are 128 random bits made in Python, because
  Lua's random is not fit, and are compared only for equality, so no counter exists that a Redis restart would reset.
- Every lease and lock script creates the epoch with `SET NX`, so UNKNOWN ends at most `lasts` after the first
  such script following a restart, with no separate initialisation and no race between pods. The grace works
  only when the epoch is lost together with the leases and locks it guards: a Redis that forgets some keys and
  keeps the epoch (an eviction, a partial restore) reads a lost lock as free, and two holders can then be live
  together. The guarantee holds on a Redis that forgets all or nothing: one instance, never a replica (it can
  lag behind the epoch or the locks) and never a partial snapshot.
- `Slots` is no extension of `locks` and reads no epoch. The epoch guards exclusion, where two holders are a
  fault; a load cap tolerates a bounded overshoot, and an epoch would refuse every take for `lasts` after a
  restart.
- A lock is not a lease: `Leases.renew` extends a live lease for any caller, so a lock built on it would be
  held for ever by the losers that keep polling; `extend` needs the generation.
- `LockState` and `LeaseState` stay two wire shapes over one Lua decision (`hold_state`): each reply shape is
  private to its decoder under one script SHA, and a batch reply cannot carry a nil per holder. Reopen it when
  a third hold kind gains a state read or the hold state gains a field.
- A lapse leaves the expiry ZSET in the script that notices it, so a claim on a lapse never touches the expiry
  that decides ALIVE. The serving loop extends every pending claim of its batch, so claims do not run out
  while earlier handlers run.
- A hold surely runs for its span from the loop time just before the last call that succeeded, because Redis
  stamps the end no earlier than the call's start; a `StoreError` leaves that time unchanged, and a False
  answer loses the hold. `deadlines` (a claim's `surely_until`, which only marks it not kept) and `locks`
  (the `asyncio.timeout_at` of `held`, which cuts off a hung call) keep two mechanisms, because one class over
  both would hide that difference. Reopen it when a third hold kind needs the rule or the two mechanisms
  converge.

## 7. Not chosen

- Redis Streams: they keep history and need consumer groups, offsets and trimming; a re-read at
  `on_resync` already restores any state a lost wake described.
- One channel per address: the channels grow with the data and every reconnect resubscribes them all.
- A heartbeat of tandem's: it reopens if a host meets a silent half-open connection in operation.

## 8. Risks and Technical Debt

- Redis pub/sub is at most once: a wake published while a subscription is down is lost, and only the host's
  re-read at `on_resync` and its handling of a failed `publish` bring the pods back in line.
- The reader blocks in a read with no timeout, as redis-py's pub/sub does, so a connection that dies without
  closing is noticed late. A slow synchronous handler holds every later wake, and a long first re-read
  delays the entry's return.

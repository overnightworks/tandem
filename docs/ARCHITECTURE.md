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

*Module layers and enforced import boundaries: all imports run strictly downward, so the layers keep `testing` from its siblings and every lower module, while a forbidden contract keeps it from the package root, `locks` and `leases`; `locks`, `leases`, `deadlines`, `slots`, and `testing` also import Foundation modules (`client`, `errors`, `keys`, `spans`) as needed, while only `script` imports `lua` and only `script` and `wake` import `redis_errors` (derived from `.importlinter` and `src/tandem/*.py`).*

Module owners in `tandem`:

- `wake` owns `WakeChannel` and `Wake`: the `PUBLISH`, the frame of a payload, and the pub/sub connection of
  each `following` with the back-off loop around it and what a host would otherwise write around that loop
  (readiness, the bounded start, serialised handling, the sender's trace).
- `keeping` owns what `kept`, `held` and the serving loop share: the loop that repeats an attempt until it is
  stopped, what a repeating background run writes (its first failure and its recovery), the shielded exit that
  outlives a cancelled caller, what a failed store call at that exit says (`reason_named`, `failure_fields`),
  and `Liveness`. It has no logger; every line stays on its caller's.
- `deadlines` owns `Deadlines` and `Due`: the deadline scripts, the serving loop over any
  deadline queue (`serve_due`) and the drop of a claimed key it cannot read, which each queue's owner logs
  under its own event.
- `leases` owns `Leases` and its records: the lease scripts, `kept` and the sweep. Its lapse queue is a
  `DeadlineQueue` of `deadlines`, and `serve_lapses` runs the loop of `deadlines` on it, so a lapse is claimed,
  extended and finished like a deadline. Among the modules only `leases` imports `deadlines`
  (`tandem/__init__.py` imports it as the package's surface).
- `locks` owns `Locks`, `LockState` and `LockLost`: the lock scripts, the generations and the keeper of `held`.
  It shares the app's epoch with `leases`, and neither imports the other (an `independence` contract over the
  two); `locks` also imports no `deadlines` (a `forbidden` contract); it has no lapse queue.
- `slots` owns `Slots`. It is no extension of `locks`: a lock does exclusion with fencing and the epoch, a slot
  counts holders per pool and reads no epoch.
- `lua` owns `LUA_KIT`, the one implementation of each transition that the classes and a host's script run;
  `script` owns `Script`, which prepends it, runs by SHA and reloads on `NOSCRIPT`, `ScriptFamily`, which
  gives a class's scripts their KEYS, their constant start of ARGV and the decoding of a reply (None for
  what is no text), and `fresh_token`; `spans` owns the check of a `timedelta` argument, its form in
  milliseconds and the reading of a reply's milliseconds (None when no `timedelta` holds them); `client` owns
  `Client`.
- `keys` owns every name tandem gives in Redis and the check of a key prefix and a kind.
- `testing` owns the helpers for a host's tests. The in-memory wake channel extends `wake`'s one base of
  `following`, so a host's tests run the real handler dispatch, and the `following` cells run against it and
  against Redis alike, so a drift fails tandem's CI.
- `redis_errors` owns `is_outage` and `store_error`, the one mapping of a redis-py failure onto `StoreError`
  and its classification as an outage or a refusal.
- `errors` owns `StoreError`, `FailureReason`, and the back-off of the following and serving loops; it imports
  no `redis`.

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

A deadline is in one of three places; every arrow is one Lua script on Redis `TIME`:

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

Per kind there are a due ZSET scored by the due time in ms, a claimed ZSET scored by the claim's expiry and
a HASH from key to the current token. A claim is valid exactly while its token is the current one, so `set`,
`cancel` and a takeover void the old claim in the script that moves the key.

A lease is in the expiry ZSET while it lives and its generation is in a HASH; a lock is one ZSET member scored
by its expiry and one HASH field holding its generation. Every lease and lock script reads `TIME` and sets the
epoch when absent. The scripts that read one holder do so through `tandem.lease_state` or `tandem.lock_state`,
the functions a host's fence or admit script calls, so they and a fence cannot disagree about which generation
is live; only `live`, the sweep and a lock's `acquire` read a range of holders.
An ended or expired lease becomes a lapse in the lapse queue, claimed by `serve_lapses`. An absent holder
reads gone (a lock: free) only once `lasts` have passed since the epoch, UNKNOWN before, and
`acquire` returns None then.

A slot family is one ZSET of every live hold, scored by its expiry; a hold's member is the JSON of its
random part followed by its pools. A take prunes the expired members, counts the live ones per pool,
refuses when any pool is at its cap and else adds its member, in one script; a release removes the member.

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
serving loops ride out both as failed rounds with a back-off and end only when cancelled; `kept` and `held`
retry a failed background call after `every`, `held` until `lasts` have passed since its last success, and
both log a failed end or release at their exit without raising it, so it never replaces how the block ended;
`following` rides out an outage and ends on a refusal, which is its `on_failed` contract; `publish` says
nothing of whether the wake arrived. The [reference](reference.md) says how a failure reaches the host.

**Logging.** Every log point writes through logline's event contract on a standard-library logger
`tandem.<module>`: a literal `<noun>.<verb_past>` event with its fields in `extra=`. tandem never calls
`configure` or structlog: the host owns the process's logging. A run of failed rounds or background calls
costs two lines, its first failure and its recovery, not one per round per pod. No line carries a generation,
a value that can end a lease, or a slot's pool or token. Each round and each handling of a serving loop runs
in its own trace, shared with the host handler's lines. The [reference](reference.md#what-tandem-logs) lists
the events; they are public.

**Proof strategy.** The tests run every cell against a real Redis, and the `backend` cells also run
on fakeredis, the `following` cells also on the in-memory wake channel of `tandem.testing`; the lowest direct
dependency floors run the same tests. An import contract keeps the `redis` adapter out of the core (`errors`,
`keeping`, `keys`, `lua`, `spans`), and adapter-bound test modules carry the `integration` mark. Branch coverage is 100 %,
measured over all tests. `AGENTS.md` names the commands and the rules for waits and outages.

## 6. Constraints and reasons

- Each `following` opens one pub/sub connection of its own from the host's client: a subscribed connection
  cannot run other commands. On leaving the context it cancels and awaits its reader, which unsubscribes and
  closes the connection.
- `on_resync` is called for every `subscribe` confirmation Redis sends, including the one redis-py's own
  re-subscription triggers inside the client's retry budget, so tandem never changes the host's client
  settings, pool or `Retry`.
- `publish` is one `PUBLISH` under the host client's own `Retry`, never queued: a queued wake would outlive
  the state it describes, and tandem has no client of its own, so the host's retry, pool and timeouts
  govern it as they govern every other command. A retry cannot tell a lost request from a lost reply, so a
  wake can arrive twice, and a duplicate is harmless because a wake names what changed, never its
  content; the [reference](reference.md) says when `publish` ends.
- The wake payload is a frame that carries the sender's traceparent beside the address. The handlers are
  synchronous and run on `following`'s one reader task, so handling is one at a time in Redis's order. The channel's version segment is a contract between pods
  of different releases; the [reference](reference.md#redis-layout-and-retries) states the frame and what a
  change costs a host.
- `held` cancels the task that entered its block, as `asyncio.timeout` does, and repeats the cancel every
  `every` until the block ends, because a cancel scope or a handler that swallows `CancelledError` can absorb
  one. It withdraws each cancel it delivered at the exit and raises `LockLost` only when no cancel of the
  host's remains, so neither the host's cancellation nor an inner `asyncio.timeout` is turned into something
  else. That needs entry and exit in one task; a block that enters through another task passes
  `cancel_on_loss=False` and fences itself.
- Every transition of a deadline, lease, lock or slot is one Lua script that reads `TIME`: no pod clock is
  involved and no transition interleaves with another.
- A deadline key or lock name is a ZSET member and a HASH field, never a key segment, so a free-form value
  cannot reach a fixed key. A slot's pools live only inside its member, never in a key segment. The segment
  after `v1` is one of the fixed tokens `epoch`, `d`, `l`, `lock` and `slot`, and a caller's `kind` or `family`
  appears only after its token and before a fixed suffix.
- Generations, claim tokens and the random part of a slot token are 128 random bits from `secrets`, generated
  in Python because Lua's random is not fit, compared by equality and never ordered, so no counter is needed
  that a Redis restart would reset.
- The epoch is created by `SET NX` inside every lease and lock script, so UNKNOWN ends at most `lasts` after
  the first command after a restart, with no separate initialisation and no race between pods. The grace
  works only when the epoch is lost together with the leases and locks it guards: a Redis that forgets some
  keys and keeps the epoch (an eviction, a partial restore) reads a lost lock as free, and two holders can
  then be live together. The guarantee holds on a Redis that forgets all or nothing: one instance, never a
  replica (it can lag behind the epoch or the locks) and never a partial snapshot.
- `Slots` reads and writes no epoch: after a Redis restart takes are granted at once, so a cap can be
  exceeded by the lost holds for at most `lasts`. The epoch guards exclusion, where two holders are a fault;
  a load cap tolerates a bounded overshoot, and an epoch would refuse every take for `lasts` after a restart.
- A lock is not a lease: `Leases.renew` extends a live lease for any caller, so a lock built on it would be
  held for ever by the losers that keep polling; `extend` needs the generation.
- `tandem.lock_state` returns nil for a free lock, so `if tandem.lock_state(...) then` fails closed: a held
  lock and an unsettled epoch both refuse, in one atomic step with the host's write.
- A fence writes only on `'live'` with its own generation: nil and `'unknown'` both refuse.
- `LockState` and `LeaseState` stay two wire shapes with two decoders over one Lua decision (`hold_state`): each reply shape is private to its decoder under one script SHA, and a batch reply cannot carry a nil per holder. Reopen it when a third hold kind gains a state read or the hold state gains a field.
- A lapse leaves the expiry ZSET for the lapse queue in the script that notices it, so a claim on a lapse
  never touches the expiry that decides ALIVE. The serving loop extends every pending claim of its batch, so
  claims do not run out while earlier handlers run.
- A hold surely runs until loop time just before the last call that succeeded, plus its span, because Redis
  stamps the end no earlier than the call's start. A `StoreError` leaves that time unchanged, and a refusal
  loses the hold. `deadlines` (a claim's `surely_until`) and `locks` (the `asyncio.timeout_at` of `held`) each
  keep their own mechanism: `locks` reschedules a timeout and cancels a hung call, `deadlines` keeps a float it
  polls and only marks the claim not kept, and a class over both would hide that difference. Both read the
  loop clock through `keeping.loop_time`. Reopen it when a third hold kind needs the rule or the two
  mechanisms converge.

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

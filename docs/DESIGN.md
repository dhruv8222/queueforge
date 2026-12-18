# QueueForge design

Status: draft 2, for review. No code has been written yet.

## The idea in one minute

1. A client sends a job to the REST API ("send this email").
2. The API saves the job in Redis and returns immediately.
3. A worker claims the most urgent job, runs the matching handler function, and reports the result.
4. If the handler fails, takes too long, or the worker crashes, the job is tried again later.
5. If it keeps failing, it is set aside as `dead` so a person can look at it.

Two promises shape everything below:

- **A job is claimed atomically.** Two workers can never take the same waiting job.
- **Delivery is at-least-once.** A job may occasionally run twice, so handlers should be idempotent (running twice has the same effect as running once).

## 1. Job state machine

### States

| State | Meaning | Finished? |
|---|---|---|
| `waiting` | Ready to run now. | No |
| `delayed` | The client asked for it to run later. It has not been tried yet. | No |
| `active` | A worker has claimed it and is running it. | No |
| `failed` | The last attempt failed. It is pausing before an automatic retry. | No |
| `completed` | The handler succeeded. | Yes |
| `dead` | All attempts were used up. Only a manual retry can revive it. | Yes, unless retried |

`failed` is temporary and `dead` is not. Together, the `dead` jobs are our dead letter queue (DLQ).

### Transitions

```mermaid
stateDiagram-v2
    [*] --> waiting: T1 enqueue, no delay
    [*] --> delayed: T2 enqueue, with delay
    delayed --> waiting: T3 delay is over
    waiting --> active: T4 worker claims
    active --> completed: T5 handler succeeds
    active --> failed: T6 attempt lost, attempts remain
    active --> dead: T7 attempt lost, none remain
    failed --> waiting: T8 backoff is over
    dead --> waiting: T9 manual retry
```

An attempt is "lost" in one of three ways: the handler throws, the handler runs past its `timeoutMs`, or the worker's lease expires.

| # | Change | Triggered by | Lua script |
|---|---|---|---|
| T1, T2 | new → `waiting` / `delayed` | API | `enqueue` |
| T3, T8 | `delayed` / `failed` → `waiting` | Timer in each worker | `promote` |
| T4 | `waiting` → `active` | Worker | `claim` |
| T5 | `active` → `completed` | Worker | `complete` |
| T6, T7 | `active` → `failed` / `dead`, handler threw or timed out | Worker | `fail` |
| T6, T7 | `active` → `failed` / `dead`, lease expired | Timer in each worker | `reap` |
| T9 | `dead` → `waiting` | API | `retry` |

Any other change is illegal. Each script checks the current state before changing it. Enqueuing with a repeated idempotency key causes no transition.

### Decisions: claiming and crashes

**Every transition is one Lua script.**
Redis runs a script from start to finish without running other commands in between. Moving a job means updating both its state and the collection it sits in, and a script keeps those two in step.
- *Rejected: separate commands.* A crash between them could lose a job, and two workers could read the same job.
- *Rejected: `MULTI`/`EXEC`.* It groups commands, but cannot use the result of one (the popped job ID) in the next.
- *Rejected: `BZPOPMIN`.* It pops a job atomically and can wait for work without polling, but it cannot also record the lease in the same step. A crash just after the pop would lose the job.

**A claim is a lease, not permanent ownership.**
A crashed worker cannot tell us it crashed. So a claim lasts 30 seconds, and a healthy worker renews it every 10 seconds with a `heartbeat` script. If renewals stop, the lease expires and `reap` recovers the job.
- *Rejected: no lease.* Jobs held by a crashed worker would be stuck in `active` forever.
- *Rejected: one long lease without heartbeats.* Crash recovery would be slow, and a job longer than the lease would always run twice.

**Each claim has its own random `leaseToken`.**
Suppose worker A freezes, its lease expires, and worker B claims the job. When A wakes up, it must not mark B's attempt as completed. `complete`, `fail` and `heartbeat` therefore do nothing unless the caller's token matches the stored one.
- *Rejected: using the attempt number as the token.* A manual retry resets that number, so an old worker could match by accident.
- The token protects the job's *record*. It cannot undo side effects, such as an email A already sent. That is why handlers need to be idempotent.

**Attempts are counted at claim time.**
A job that crashes its worker never reaches the "report failure" step. Counting at claim time means such a job still runs out of attempts.
- *Rejected: counting when a failure is reported.* A job that always crashes its worker would be retried forever.

**A crash is treated like any other failure.**
Both use the same rule: `failed` if attempts remain, otherwise `dead`.
- *Rejected: sending crashed jobs straight back to `waiting`.* It recovers faster, but a job that kills workers would do so again immediately.

### Decisions: timeouts

**The worker enforces `timeoutMs`, and a timeout is an ordinary failure.**
A handler that hangs would otherwise keep renewing its lease and stay `active` forever. For each attempt, the worker:

1. Starts the handler, the heartbeat, and a timer set to `timeoutMs`. It gives the handler an `AbortSignal`, Node's standard way to say "please stop".
2. Waits for whichever comes first: the handler finishing or the timer firing.
3. If the timer fires, it stops the heartbeat, triggers the signal, and calls `fail` with the error `Timed out after <n> ms`.

That triggers T6 (`failed`) if attempts remain, or T7 (`dead`) if not. The heartbeat stops first on purpose: if the call to `fail` cannot reach Redis, the lease still expires and `reap` makes the same transition.

Each attempt gets the full `timeoutMs`. Time spent waiting or backing off does not count.

There are two limits to understand:
- **JavaScript cannot forcibly stop a running function.** A handler that ignores the signal keeps running in the background, possibly alongside the retry. Its late result is ignored, but its side effects are real. Handlers should pass the signal to whatever they call, such as `fetch`.
- **A handler stuck in a synchronous loop blocks the whole worker.** The timer cannot fire, but neither can the heartbeat, so the lease expires and *another* worker reaps the job. With only one worker, nothing recovers until it is restarted.

Alternatives:
- *Rejected: running each handler in a child process or worker thread.* These can be killed, which removes both limits, but they add a lot of complexity for v1.
- *Rejected: letting `reap` enforce the timeout.* It could mark the job as failed, but could not signal the handler to stop.
- *Rejected: a separate `timed_out` state.* It would follow exactly the same rules as `failed`. `lastError` already records the reason.
- *Rejected: no timeout by default.* Forgetting to set it would bring the hanging problem back, so every job has one (default 60 seconds).

### Decisions: retries

**Retries use exponential backoff.**
The pause is `backoffMs × 2^(attemptsMade − 1)`, capped at 1 hour. With the default of 1000 ms, the pauses are 1 s, 2 s, 4 s and so on. This gives a struggling service time to recover.
- *Rejected: immediate retries.* All attempts could be used up during a brief outage.

**Jitter is optional, per job, and off by default.**
If 1,000 jobs fail together during an outage, plain backoff retries them all together too. Jitter spreads them out by making each pause a random length. With `jitter: true`:

```
pause = cappedBackoff × (0.5 + 0.5 × r)      where r is random, from 0 up to 1
```

So a 4 s pause becomes something between 2 s and 4 s. It is off by default so that timing is easy to follow while learning.
- *Rejected: "full" jitter (anywhere from 0 to the whole pause).* It spreads jobs out better, but some would retry almost immediately.
- *Rejected: one setting for the whole worker.* `backoffMs` is set per job, so its jitter belongs there too.

**The random number is passed in, not created in the script.**
The worker accepts a `random` function, which is `Math.random` by default, and sends its result to Lua as an argument. Tests supply a function that returns a fixed value: `r = 0` always gives exactly half the pause. `reap` handles up to 100 jobs per call, so it receives 100 numbers. Sharing one number would make the whole batch retry together.
- *Rejected: `math.random` inside Lua.* Tests could not control it. Redis has also traditionally seeded it the same way for each script run, which would give many jobs the same "random" pause.
- *Rejected: replacing the global `Math.random` in tests.* It affects all other code in the process and hides the dependency.

**`failed` and `delayed` are separate states.**
Both mean "wait until a certain time", but for different reasons: one is planned and the other is a problem. Keeping them apart makes the counts useful.
- *Rejected: putting retries into `delayed`,* as some queues do. It needs one fewer collection, but hides failures.

**Every worker runs the `promote` and `reap` timers, once per second.**
The scripts are atomic, so it is safe for several workers to run them at once. Each call handles at most 100 jobs so that it does not block Redis for long. `promote` takes up to 50 from each of `delayed` and `failed`, so a flood of one cannot hold up the other.
- *Rejected: a separate scheduler process.* It is one more thing to run, and nothing would be promoted if it went down.
- *Rejected: Redis key-expiry notifications.* They are lost if nobody is listening at that moment.
- The cost: jobs can start about a second late, and nothing is promoted while no workers are running.

### Decisions: the worker loop

**A worker serves one queue and runs one job at a time.** `WORKER_QUEUE` names the queue (default `email`). To process more at once, run more workers.
- *Rejected for now: several jobs at once in one worker.* It suits handlers that mostly wait, but makes shutdown and timeouts harder to follow.

**After finding the queue empty, a worker waits 500 ms before trying again.** A new job may therefore start up to half a second late.
- *Rejected: trying again immediately.* It would keep Redis and the worker busy for nothing.

**On Ctrl+C or `SIGTERM`, a worker finishes its current job and claims no more.** A second signal stops it immediately, and the lease then recovers the job.
- *Rejected: always stopping immediately.* Every restart would cost the running job an attempt.

## 2. Redis key schema

All keys for a queue start with `qf:{<project>:<queue>}:`. In v1 the project is always `default`, so the `email` queue uses:

| Key | Type | Stores | Score |
|---|---|---|---|
| `qf:{default:email}:job:<id>` | Hash | All fields of one job | n/a |
| `qf:{default:email}:waiting` | Sorted set | Job IDs | Priority, then time due |
| `qf:{default:email}:delayed` | Sorted set | Job IDs | When to run |
| `qf:{default:email}:active` | Sorted set | Job IDs | When the lease expires |
| `qf:{default:email}:failed` | Sorted set | Job IDs | When to retry |
| `qf:{default:email}:completed` | Sorted set | Job IDs | When the record will be deleted |
| `qf:{default:email}:dead` | Sorted set | Job IDs | When it died |
| `qf:{default:email}:idem:<idempotencyKey>` | String, expires | The job ID created with that key | n/a |

Between scripts, an unfinished or dead job's ID is in **exactly one** of the six state collections, and it matches the `state` field in its hash. Tests can check this rule directly.

### Example: what `claim` does

1. `ZPOPMIN` takes the ID with the lowest score from `waiting`. If there is none, return nothing.
2. `ZADD` the ID to `active`, scored with now + 30 seconds.
3. Update the hash: `state = active`, add 1 to `attemptsMade`, save `leaseToken` and `startedAt`.
4. Return the job.

All four steps are one atomic script.

### Decisions: priority order

**`waiting` is a sorted set, scored so that priority always comes first.**

```
score = priority × 10^13 + runAt
```

`runAt` is when the job became due, in milliseconds. For a job with no delay, that is its enqueue time. A lower score is claimed first, so a lower `priority` number is more urgent.

Timestamps have 13 digits and stay below 10^13 until the year 2286, so time can never outweigh a priority level. For example, using a short made-up time:

| Job | Priority | Due | Score | Claimed |
|---|---|---|---|---|
| A | 5 | 1000 | 50000000001000 | 2nd |
| B | 5 | 2000 | 50000000002000 | 3rd |
| C | 1 | 3000 | 10000000003000 | 1st |

- *Rejected: a list.* This was the first draft. It is faster, but only supports first in, first out.
- *Rejected: one list per priority.* It is also fast, but `claim` must check up to ten keys, and counting or listing must combine them.
- *Rejected: Redis Streams.* Consumer groups already provide claiming and crash recovery, but have no priorities. Delays, backoff and a DLQ would still be ours to build.
- *Rejected: Pub/Sub.* Messages disappear if no worker is listening.

**`priority` is a whole number from 0 to 9, default 5.** Anything else is rejected with `400`. Ten levels are plenty, and the default leaves room on both sides. The range also keeps scores exact: Redis scores are exact for whole numbers up to about 9 × 10^15, and ours stay below 10^14.
- *Rejected: any integer.* Large values would lose precision, and jobs would quietly run in the wrong order.
- `delayMs` is limited to one year, so a huge delay cannot push a job into the next priority level.

**Tradeoff: low-priority jobs can starve.** If urgent jobs keep arriving faster than workers finish them, low-priority jobs never run. We accept this because strict priority is easy to understand and predict. If it becomes a problem, add workers or put the low-priority work in its own queue with its own workers.
- *Rejected: aging (jobs become more urgent as they wait).* It prevents starvation, but scores must be updated regularly and the order is harder to explain.
- *Rejected: a smaller multiplier.* With `priority × 60000`, each level would be worth only a one-minute head start. This is a cheap form of aging, but priority would no longer be a firm guarantee.

**A retried job is ordered by when its retry became due, not by when it was first created.** It keeps its priority, and goes behind same-priority jobs that were already due. A manual retry uses the current time, so it goes to the back of its level. Delayed jobs follow the same rule.
- *Rejected: keeping the original enqueue time.* Retries would jump ahead of jobs that have not had a single attempt, so a group of failing jobs could keep holding up healthy ones.
- *Rejected: using the moment `promote` ran.* Jobs promoted together would all get the same time and lose their order.
- The cost: with a long backlog, a retry waits for its backoff *and* for its turn.

**Jobs due in the same millisecond have no guaranteed order.** Redis breaks ties by comparing IDs, and ours are random.
- *Rejected: a counter to break ties.* It gives an exact order, but needs another key and a more complicated score. With several workers, jobs overlap anyway.

### Decisions: idempotency keys

**`enqueue` claims the key and creates the job in one script.** If the client sent an `idempotencyKey`:

1. `GET` the key. If it points to a job that still exists, return that job. The API returns `200`.
2. Otherwise, the key is new or its job's record has been deleted. `SET` the key to the new job ID with a 24-hour expiry, and create the job. The API returns `201`.

Reading and then writing is safe here only because both happen inside one script.

- *Rejected: running `SET NX` as a separate command, before creating the job.* A crash in between would leave a key pointing to a job that does not exist.
- *Rejected: checking with `GET` as a separate command.* Two identical requests could both see "not there" and both create a job.
- *Rejected: using the client's key as the job ID.* It needs one fewer key, but ties how long we deduplicate to how long we keep the job.

**The key lasts 24 hours from the first request; repeats do not extend it.** Most client retries happen within seconds or minutes. A day also covers a client that was down overnight, without using memory forever.
- *Rejected: a few minutes.* A client recovering from a longer outage would create duplicates.
- *Rejected: never expiring.* Memory use would grow with every key ever sent.
- Because of step 2, protection ends early if a completed job is deleted sooner. If you shorten the retention period below 24 hours, you also shorten this window for completed jobs.

Rules worth knowing:
- Keys are separate for each queue.
- **If the key matches, the rest of the request is ignored,** even if it differs. Clients must use a new key for each new job. *Rejected for now: returning an error when the body differs.* It catches client bugs, but requires storing and comparing a fingerprint of each request.
- A repeated key returns the existing job in any state. If that job is `dead`, use the retry endpoint.
- This prevents duplicate *jobs*, not duplicate *runs*. Handlers still need to be idempotent.

### Decisions: key names and storage

**The project is part of every key from the start.** In v2, projects will keep different users' queues apart. Including the name now means existing data will not need renaming. Project and queue names cannot contain `:`, so `default:email` can only be read one way.
- *Rejected: adding it in v2.* Every stored key would have to be migrated.
- *Rejected: a separate Redis database per project.* Redis has 16 by default, and Redis Cluster supports only one.

**Braces surround the project and queue names.** In Redis Cluster, the part in braces decides where a key lives, so one queue's keys stay together. We run a single Redis, but this costs nothing now and is awkward to change later.
- Limitation: some scripts work out job keys from IDs they find while running. Redis officially wants every key declared up front. This works on a single Redis, and it is a known compromise.

**A hash for each job.** Scripts can change one field, such as `state`, without touching the rest.
- *Rejected: one JSON string per job.* Every small change would mean decoding and rewriting the whole job.

**One collection per state.** Counting or listing jobs in a state is then easy. They are sorted sets because "which jobs are due?" is a quick range query.
- *Rejected: only a `state` field.* Counting the dead jobs would mean scanning every job.

**Redis provides the time.** Scripts call Redis `TIME`, so all lease and delay decisions use one clock.
- *Rejected: each worker's own clock.* A worker whose clock is wrong could expire healthy leases.

### Decisions: how long jobs are kept

**Completed jobs are kept for `COMPLETED_RETENTION_SECONDS`, default 86400 (24 hours).** This environment variable is read by the worker, which must refuse to start if the value is not a whole number from 1 to 3153600000 (100 years). A heavy k6 test can use a short period to limit memory use.

`complete` works out the deletion time, sets the hash to expire then, and uses that time as the score in `completed`. It also removes IDs whose time has passed. Counts and lists skip expired IDs, in case no job has completed recently to trigger that cleanup.

- *Rejected: scoring by completion time.* The API would also need to know the retention period to count correctly, and the two settings could disagree. With the deletion time, a changed setting affects only jobs that complete afterwards.
- *Rejected: a fixed period in the code.* Load tests and normal use need different values.
- *Rejected: keeping the latest N jobs.* It limits memory better, but a busy queue could delete a result seconds after it finished.
- *Rejected: deleting on completion.* Clients could not tell "completed" from "never existed".

**Dead jobs are kept until retried.** They need a person's attention, so they should not disappear by themselves. The cost is that ignored dead jobs use memory indefinitely.

### Redis settings we depend on

- **Append-only file on (`appendonly yes`, `appendfsync everysec`).** Jobs survive a Redis restart, but a hard crash can lose roughly the last second of writes. At-least-once delivery holds only for writes that Redis kept. Syncing on every write is safer but much slower.
- **`maxmemory-policy noeviction`.** When full, Redis rejects new jobs rather than silently deleting existing ones.

## 3. Job object

### Set by the client

| Field | Type | Default | Allowed | Purpose |
|---|---|---|---|---|
| `queue` | string | required, in URL | 1–64 letters, digits, `-`, `_` | The queue it belongs to. |
| `type` | string | required | 1–64 characters | Chooses the handler, e.g. `send-email`. |
| `payload` | JSON | `{}` | Any JSON | Input for the handler. |
| `priority` | integer | 5 | 0–9 | Lower is more urgent. |
| `maxAttempts` | integer | 3 | 1–100 | Total attempts, **including the first**. |
| `backoffMs` | integer | 1000 | 1–3,600,000 (1 hour) | Base pause before a retry. |
| `jitter` | boolean | `false` | `true`, `false` | Whether to randomise the pause. |
| `timeoutMs` | integer | 60000 | 100–86,400,000 (1 day) | Longest one attempt may run. |
| `idempotencyKey` | string | none | 1–200 characters | Prevents duplicate jobs. |

### Set by QueueForge

| Field | Type | Set by | Purpose |
|---|---|---|---|
| `id` | UUID string | API | Identifies the job. |
| `state` | string | Scripts | One of the six states. |
| `attemptsMade` | integer | `claim`, `retry` | Attempts started so far. |
| `createdAt` | ms timestamp | `enqueue` | When it was accepted. |
| `runAt` | ms timestamp | `enqueue`, `fail`, `reap`, `retry` | Earliest time it may next run. Also its place in line. |
| `startedAt` | ms timestamp or null | `claim` | When the latest attempt began. |
| `finishedAt` | ms timestamp or null | Scripts | When it became `completed` or `dead`. |
| `lastError` | string or null | `fail`, `reap` | Why the latest failed attempt was lost. |
| `leaseToken` | string or null | `claim` | Proves who holds the lease. Never returned by the API. |

Redis hashes store only strings. Our code converts numbers and booleans, stores `payload` as JSON text, and leaves null fields out of the hash.

### Decisions

**Random UUIDs for IDs.** Node can generate them without a package.
- *Rejected: a Redis counter.* It is shorter, but makes IDs easy to guess and needs another key.

**`type` is separate from `queue`.** One queue can carry several kinds of job. If a worker has no handler for a type, the attempt fails in the normal way.
- *Rejected: one queue per type.* It is simple, but forces a new queue for every small task.

**Only the latest error is kept, as a short message.**
- *Rejected: a full error history.* It is useful for debugging, but grows with each attempt.
- Error messages can contain secrets, so handlers must not put any in them. Neither payloads nor `lastError` are written to logs.

**Handler return values are not stored.**
- *Rejected: a `result` field.* It uses memory and nothing needs it yet. A handler can save its own output.

## 4. REST endpoints

| Method and path | Purpose | Success | Specific errors |
|---|---|---|---|
| `POST /queues/:queue/jobs` | Add a job | `201` new, `200` repeated idempotency key | `400` |
| `GET /queues/:queue/jobs/:id` | Get one job | `200` | `404` |
| `GET /queues/:queue/jobs?state=dead` | List jobs in a state | `200` | `400` |
| `GET /queues/:queue/stats` | Count jobs in each state | `200` | `400` |
| `POST /queues/:queue/jobs/:id/retry` | Retry a dead job | `200` | `404`, `409` if not `dead` |

Any endpoint returns `400` for an invalid queue name and `503` if Redis is unavailable. A body over 100 KB gets `413`. Errors always look like this:

```json
{ "error": { "code": "JOB_NOT_FOUND", "message": "No job with that id" } }
```

### The auth hook

```
request → authenticate → route handler → Redis
```

Every request passes through one Express middleware function called `authenticate`. In v1 it checks nothing. It sets `req.project = "default"` and continues. Route handlers always take the project from `req.project` and never write `"default"` themselves.

In v2, only this function needs to change: it will check an API key, set the project that key belongs to, or return `401`.

> **v1 has no authentication.** Anyone who can reach the API can add, read and retry jobs. Run it only on your own machine or a private network.

- *Rejected: adding auth checks in v2 without a hook.* Every route would need editing, and missing one would leave a security hole.
- *Rejected: a simple shared API key in v1.* It would be replaced by v2 accounts, and could suggest more protection than it gives.
- *Rejected: putting the project in the URL.* Clients could name someone else's project. It should come from who they are, not from what they ask for.

Workers connect to Redis directly, so they do not pass through this hook. In v1 they also use the `default` project.

### Adding a job

```http
POST /queues/email/jobs

{
  "type": "send-email",
  "payload": { "userId": 42 },
  "priority": 2,
  "delayMs": 60000,
  "maxAttempts": 5,
  "backoffMs": 2000,
  "jitter": true,
  "timeoutMs": 15000,
  "idempotencyKey": "welcome-email-42"
}
```

Only `type` is required. `delayMs` defaults to 0 and may be at most one year. It is not stored; it is used to work out `runAt`. The response is the job:

```json
{ "id": "0b9f...", "queue": "email", "type": "send-email", "state": "delayed", "priority": 2, "attemptsMade": 0 }
```

(Shortened here. The real response has every field except `leaseToken`.)

### Listing and retrying

Listing accepts `limit` (default 20, maximum 100) and `offset` (default 0). `state` is required. The response is `{ "jobs": [...] }`. `completed` and `dead` jobs come newest first, and the others in the order they are due. Stats returns one count per state, such as `{ "waiting": 3, "delayed": 0, ... }`.

A manual retry sets `attemptsMade` back to 0, giving the job a full set of attempts, and clears `finishedAt`. It keeps `lastError`, so the reason it died stays visible until another attempt fails.

### Decisions

**The queue name is in every path.** It is needed to build the job's Redis key.
- *Rejected: `/jobs/:id`.* The URL is shorter, but we would need another lookup from job ID to queue.

**`delayMs` rather than an exact time.** The client's clock does not matter.
- *Rejected: accepting `runAt`.* It suits calendar-style scheduling, but brings in clock and time zone mistakes.

**`idempotencyKey` is a body field.** It sits with the other job options and is stored with the job.
- *Rejected: an `Idempotency-Key` header.* Some well-known APIs do this, but it would put one job option in a different place from the rest.

**`200` for a repeated key.** Nothing was created, so `201` would be misleading. The client still gets the job it wanted.
- *Rejected: `409 Conflict`.* A safe retry would look like an error.

**Unknown body fields return `400`.** A typo such as `prioritty` is reported, not silently ignored.
- *Rejected: ignoring them.* The job would run with a default the client did not expect.

**The API fails quickly when Redis is down.** It returns `503` at once if it is not connected, or after 2 seconds if Redis does not answer.
- *Rejected: holding commands until Redis returns,* as ioredis does by default. Clients would be left waiting.
- If the connection drops during a request, a `503` cannot say whether the job was saved. Clients should retry with the same `idempotencyKey`.

**The API listens only on `127.0.0.1`.** v1 has no authentication, so other machines cannot connect.

**Workers talk to Redis directly.**
- *Rejected: claim and complete endpoints.* They would allow workers in other languages, but add a network hop and a larger API to secure.

**Not included:** cancelling, deleting, pausing, bulk adding and repeating jobs. None have been requested.

## 5. Failure cases to test

| What goes wrong | Expected result |
|---|---|
| **Failures and crashes** | |
| Handler throws, attempts remain | `failed`, then `waiting` after the backoff |
| Handler throws on the last attempt | `dead` |
| Worker crashes, attempts remain | Lease expires, then `failed` |
| Worker crashes on the last attempt | Lease expires, then `dead` |
| Old worker reports after losing its lease | Ignored; the job is unchanged |
| **Timeouts** | |
| Handler exceeds `timeoutMs`, attempts remain | Signal triggered; `failed` with a timeout error |
| Handler exceeds `timeoutMs` on the last attempt | `dead` with a timeout error |
| Handler ignores the signal and finishes late | Late result is ignored |
| Timeout happens but `fail` cannot reach Redis | Heartbeat has stopped; lease expires and `reap` recovers the job |
| **Workers competing** | |
| Many workers claim at once | Each job is claimed by exactly one |
| Two workers promote or reap at once | Each job moves only once |
| **Priority order** | |
| Urgent job is added after less urgent ones | Urgent job is claimed first |
| Same priority, different due times | Earliest due is claimed first |
| Retried job meets same-priority jobs already due | Retried job is claimed after them |
| Priority is −1, 10, 2.5 or `"high"` | `400`; no job is created |
| **Idempotency keys** | |
| Same key is sent twice | `201`, then `200` with the same job ID; one job exists |
| Same key is sent many times at once | Exactly one `201`; one job exists |
| Same key, different body | `200` with the original job, unchanged |
| Same key in two queues | Two separate jobs |
| Same key after it expires | `201` with a new job |
| Same key after the completed job was deleted | `201` with a new job |
| **Backoff jitter** | |
| Jitter on, test supplies `r = 0` | Pause is exactly half the backoff |
| Jitter off | Pause is exactly the backoff, whatever `r` is |
| Several jobs are reaped together with jitter on | Each uses its own random number |
| **Manual retry and settings** | |
| Dead job is retried | `waiting`, with `attemptsMade` at 0 |
| Job that is not dead is retried | `409`; the job is unchanged |
| `COMPLETED_RETENTION_SECONDS` is invalid | Worker refuses to start with a clear message |

## 6. Resolved questions

| Question | Answer |
|---|---|
| Should the API require an API key? | Not in v1. The `authenticate` hook is in place, and API keys are planned for v2. Until then, use it only locally or on a private network. |
| Should jobs have a time limit? | Yes. Every job has a `timeoutMs`, 60 seconds by default. A timeout counts as a failed attempt. |
| How long should completed jobs be kept? | 24 hours by default, changed with `COMPLETED_RETENTION_SECONDS`. |

## 7. Planned for v2, not built yet

These are notes on direction, not a design. Each will need its own design before any code is written.

- **Accounts and API keys (MongoDB).** People sign up, own projects and create API keys. The `authenticate` hook uses the key to find the project. Keys are stored hashed and never logged. MongoDB holds this long-lived account data, while Redis continues to hold jobs.
- **Webhook job type.** A built-in job that sends an HTTP request to a URL the user chooses. This needs protection against SSRF (server-side request forgery), where someone uses our server to reach private addresses, such as internal services or cloud metadata.
- **Rate limits and quotas.** Limits on how fast a project can send requests and how many jobs it can store, so one project cannot crowd out the others.
- **Worker registry.** A record of which workers are running, which queues they serve and when they were last seen.
- **Listing queues.** An endpoint showing a project's queues. Today, you must already know a queue's name.
- **Live dashboard events.** Job changes are sent to the dashboard as they happen, so it does not have to keep asking.

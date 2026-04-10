# Async Python — Pattern Recognition Handbook

When you hear a problem description, use this handbook to instantly classify it across all 7 dimensions and know exactly which patterns to reach for.

---

## Part 1 — Keyword Recognition Signals

Scan the problem description for these trigger words:

### Q1: Type of Work
| You hear... | Classification |
|---|---|
| "batch", "bulk", "many", "N items", "list of", "100 requests", "for each" | **Batch** |
| "stream", "real-time", "as it arrives", "token by token", "SSE", "WebSocket", "live" | **Streaming** |
| "pipeline", "stages", "then store", "fetch then transform", "enrich", "ingest → process → write" | **Pipeline** |
| "endpoint", "API", "REST", "route", "HTTP", "FastAPI", "server", "handler" | **API Server** |
| "fan out", "aggregate", "combine results from" | **Batch** (fan-out/gather) |

### Q2: Error Handling
| You hear... | Classification |
|---|---|
| "don't stop if one fails", "collect all results", "partial results ok", "best-effort" | **Resilient** → `gather(return_exceptions=True)` |
| "all or nothing", "atomic", "if one fails abort everything", "consistent" | **Strict** → `TaskGroup` |
| "retry", "flaky", "unreliable", "transient", "exponential backoff", "eventually" | **Retry** → `retry_with_backoff()` |
| (nothing said) | Default to **Resilient** for batch, **Strict** for compound operations |

### Q3: Concurrency Limits
| You hear... | Classification |
|---|---|
| "rate limit", "throttle", "max N at a time", "don't overwhelm", "API has a limit" | **Semaphore(N)** |
| "don't let producers get ahead", "bounded queue", "backpressure", "buffer" | **Queue(maxsize=N)** |
| "as fast as possible", "no limit mentioned" | **No limit** (but still consider adding Semaphore defensively) |
| "tokens per minute", "sliding window", "bucket" | **Token bucket** (custom or `aiolimiter`) |

### Q4: Timeouts
| You hear... | Classification |
|---|---|
| "should respond within N seconds", "deadline", "SLA", "don't hang" | **Per-task timeout** → `wait_for(coro, timeout=N)` |
| "whole batch must finish in N seconds", "total time budget" | **Global timeout** → `wait_for(gather(...), timeout=N)` |
| "flaky API", "might hang forever" | **Per-task timeout** (always add this) |
| (nothing said for external APIs) | Default: add **per-task timeout** defensively |

### Q5: Result Collection
| You hear... | Classification |
|---|---|
| "collect all results", "return when done", "process afterwards" | **gather** → all at end |
| "process as they complete", "don't wait for slowest", "as soon as ready" | **wait(FIRST_COMPLETED)** loop |
| "stream output to user", "yield results", "progressive" | **Async generator** |
| "fastest wins", "race providers", "first one to respond" | **wait(FIRST_COMPLETED)** + cancel pending |

### Q6: Resource Lifecycle
| You hear... | Classification |
|---|---|
| "reuse connection", "connection pool", "DB session", "HTTP session" | **Async context manager** (`async with pool`) |
| "initialize on startup", "close on shutdown", "app lifecycle" | **FastAPI lifespan** / `asynccontextmanager` |
| (simple script, no persistent connections) | No special management needed |

### Q7: Blocking Code
| You hear... | Classification |
|---|---|
| "ML model", "inference", "CPU intensive", "image processing", "compute heavy" | **ProcessPoolExecutor** |
| "boto3", "old library", "sync SDK", "requests (sync)", "blocking I/O" | **ThreadPoolExecutor** |
| (using aiohttp, httpx, asyncpg, motor) | No executor needed — natively async |

---

## Part 2 — Decision Flowchart

```
HEAR A PROBLEM
     │
     ├─► Many similar tasks? ──YES──► BATCH
     │                                  │
     │                                  ├─ fail = stop all? ──► TaskGroup (§14)
     │                                  ├─ fail = keep going? ──► gather(return_exceptions) (§2, §4)
     │                                  ├─ fail = retry? ──► retry_with_backoff (§13b)
     │                                  ├─ rate limit? ──► + Semaphore (§9)
     │                                  ├─ process as ready? ──► wait(FIRST_COMPLETED) (§15)
     │                                  └─ race / fastest wins? ──► wait + cancel pending (§15)
     │
     ├─► Data arrives over time? ──YES──► STREAMING
     │                                      │
     │                                      ├─ LLM tokens? ──► async generator + async for (§7, §16)
     │                                      ├─ SSE/WebSocket? ──► async generator + FastAPI (§11, §7)
     │                                      └─ multiple streams concurrently? ──► gather(streams) (§2)
     │
     ├─► Staged processing? ──YES──► PIPELINE
     │                                  │
     │                                  ├─ need backpressure? ──► Queue(maxsize=N) (§8)
     │                                  └─ no backpressure? ──► chained gather calls (§2)
     │
     ├─► Building an endpoint? ──YES──► API SERVER
     │                                    │
     │                                    ├─ blocking startup/shutdown? ──► FastAPI lifespan (§11)
     │                                    ├─ fire-and-forget after response? ──► BackgroundTasks (§11)
     │                                    └─ aggregating downstream calls? ──► gather inside handler (§2)
     │
     └─► ALWAYS CHECK:
          ├─ External API? ──► add Semaphore + wait_for timeout
          ├─ Sync library? ──► run_in_executor (§17)
          ├─ Shared resource? ──► async context manager (§6)
          └─ Long-running service? ──► graceful shutdown (§18)
```

---

## Part 3 — Scenario Cards

Each card gives you: the interviewer's question → instant 7-dimension classification → what to say → what to build.

---

### BATCH SCENARIOS

---

#### Card B1 — "Call 100 LLM APIs and collect all results"

> *"Build a Python function that takes a list of 100 prompts, calls the LLM API for each, and returns all the responses."*

| Dimension | Answer | Why |
|---|---|---|
| Q1 Type | **Batch** | Same operation on many items |
| Q2 Error | **Resilient** | One bad prompt shouldn't kill the whole batch |
| Q3 Concurrency | **Semaphore(10)** | LLM APIs have rate limits; 10 is a safe default |
| Q4 Timeouts | **Per-task (30s)** | LLM calls can hang; always add a deadline |
| Q5 Results | **All at end** | Caller wants the full list back |
| Q6 Resources | **None needed** | Stateless function |
| Q7 Blocking | **No** | Use async SDK (anthropic, openai) |

**Patterns:** `Semaphore` + `gather(return_exceptions=True)` + `wait_for`

**What to say:**
> "This is a batch fan-out problem. I'll use `asyncio.gather` to run all 100 calls concurrently, but wrap them in a `Semaphore` to cap at 10 concurrent requests — LLM APIs rate-limit by default. Each call gets a `wait_for` timeout of 30 seconds so nothing hangs. I'll use `return_exceptions=True` so one bad prompt doesn't abort the rest."

**Core structure:**
```python
semaphore = asyncio.Semaphore(10)

async def call_with_guard(prompt):
    async with semaphore:
        return await asyncio.wait_for(call_llm(prompt), timeout=30.0)

results = await asyncio.gather(
    *[call_with_guard(p) for p in prompts],
    return_exceptions=True,
)
```

---

#### Card B2 — "Fetch from 3 microservices for a single response"

> *"Our API response needs data from User Service, Order Service, and Inventory Service. How do you fetch all three efficiently?"*

| Dimension | Answer | Why |
|---|---|---|
| Q1 Type | **Batch (fan-out/gather)** | 3 independent calls, combine results |
| Q2 Error | **Strict** | All 3 are required — if User Service fails, the response is incomplete |
| Q3 Concurrency | **No limit** | Only 3 calls — no rate limit concern |
| Q4 Timeouts | **Per-task (5s)** | SLA-sensitive user-facing request |
| Q5 Results | **All at end** | Need all 3 before returning |
| Q6 Resources | **Shared HTTP session** | Reuse `aiohttp.ClientSession` across requests |
| Q7 Blocking | **No** | Use aiohttp |

**Patterns:** `TaskGroup` or bare `gather()` + `wait_for` per call + shared session

**What to say:**
> "Since all three services are required for a valid response, I'll use `TaskGroup` — if any one fails, it immediately cancels the others and surfaces the error. Each call gets a 5-second timeout because this is user-facing. I'll reuse a shared `aiohttp.ClientSession` to avoid connection overhead per request."

**Core structure:**
```python
async with asyncio.TaskGroup() as tg:
    user_task = tg.create_task(
        asyncio.wait_for(fetch_user(session, user_id), timeout=5.0)
    )
    order_task = tg.create_task(
        asyncio.wait_for(fetch_orders(session, user_id), timeout=5.0)
    )
    inventory_task = tg.create_task(
        asyncio.wait_for(fetch_inventory(session, item_id), timeout=5.0)
    )

return {
    "user": user_task.result(),
    "orders": order_task.result(),
    "inventory": inventory_task.result(),
}
```

---

#### Card B3 — "Check which URLs are alive from a CSV of 10k URLs"

> *"Given a file with 10,000 URLs, write an async script to check which ones return HTTP 200."*

| Dimension | Answer | Why |
|---|---|---|
| Q1 Type | **Batch** | Same check on every URL |
| Q2 Error | **Resilient** | One bad URL is expected — collect all results |
| Q3 Concurrency | **Semaphore(50)** | 10k URLs would open 10k connections without a cap |
| Q4 Timeouts | **Per-task (10s)** | Dead URLs hang without a timeout |
| Q5 Results | **All at end** (or process-as-complete if writing to file) | Depends on output format |
| Q6 Resources | **Shared session + TCPConnector** | Essential at this scale |
| Q7 Blocking | **No (aiohttp)** | |

**Patterns:** `aiohttp.ClientSession(TCPConnector)` + `Semaphore` + `gather(return_exceptions=True)` + `wait_for`

**What to say:**
> "At 10k URLs, connection management matters. I'll use a single `aiohttp.ClientSession` with a `TCPConnector(limit=50)` to cap open sockets, plus a `Semaphore(50)` for explicit control. Every check gets a 10-second `wait_for` timeout — dead URLs will just hang otherwise. `return_exceptions=True` means one timeout doesn't kill the batch."

---

#### Card B4 — "Race multiple LLM providers, return the fastest"

> *"We have 3 LLM providers. For latency-sensitive requests, call all three simultaneously and return whichever responds first."*

| Dimension | Answer | Why |
|---|---|---|
| Q1 Type | **Batch (race)** | Fan-out to multiple providers |
| Q2 Error | **Resilient** | If one provider fails, others might still succeed |
| Q3 Concurrency | **No limit** | Only 3 calls — send all simultaneously |
| Q4 Timeouts | **Per-task + global** | Don't wait more than 10s total |
| Q5 Results | **Race — first wins** | Cancel the slow ones |
| Q6 Resources | **None** | |
| Q7 Blocking | **No** | |

**Patterns:** `asyncio.wait(FIRST_COMPLETED)` + cancel pending tasks

**What to say:**
> "This is a hedged request pattern — send all three concurrently and take the winner. I'll use `asyncio.wait` with `FIRST_COMPLETED` to get the first result, then cancel the remaining tasks to avoid wasting API credits. I'll wrap the whole thing in a global 10-second timeout."

**Core structure:**
```python
tasks = {asyncio.create_task(call(p)): p for p in providers}
done, pending = await asyncio.wait(
    tasks, return_when=asyncio.FIRST_COMPLETED, timeout=10.0
)
for t in pending:
    t.cancel()
winner = done.pop()
return winner.result()
```

---

#### Card B5 — "Validate 50 records, retry failures"

> *"We have 50 data records to validate against an external API. The API is flaky — add retry logic."*

| Dimension | Answer | Why |
|---|---|---|
| Q1 Type | **Batch** | Same operation on each record |
| Q2 Error | **Retry** | Explicit requirement; flaky API |
| Q3 Concurrency | **Semaphore(10)** | External API — rate limit defensively |
| Q4 Timeouts | **Per-task (15s)** | Each attempt has a deadline |
| Q5 Results | **All at end** | Need full validation report |
| Q6 Resources | **None** | |
| Q7 Blocking | **No** | |

**Patterns:** `retry_with_backoff` + `Semaphore` + `gather(return_exceptions=True)`

**What to say:**
> "Two layers here: retry logic wrapping each individual call (exponential backoff, max 3 attempts), and a Semaphore limiting to 10 concurrent validations so we don't hammer the flaky API. After all retries are exhausted, I still use `return_exceptions=True` to get a full report of what succeeded and what ultimately failed."

---

### STREAMING SCENARIOS

---

#### Card S1 — "Stream LLM output token by token"

> *"Build a FastAPI endpoint that proxies an LLM call and streams the tokens back to the client as they arrive."*

| Dimension | Answer | Why |
|---|---|---|
| Q1 Type | **Streaming** | Tokens arrive incrementally |
| Q2 Error | **N/A** | Single call; handle in try/except |
| Q3 Concurrency | **Per-request Semaphore** | Limit concurrent open streams to the LLM |
| Q4 Timeouts | **First-token timeout** | Detect stuck streams early |
| Q5 Results | **Stream incrementally** | Yield each chunk as it arrives |
| Q6 Resources | **Shared LLM client** | Initialize in lifespan |
| Q7 Blocking | **No** | Async SDK |

**Patterns:** FastAPI `StreamingResponse` + `async for chunk in stream` + lifespan for client

**What to say:**
> "FastAPI's `StreamingResponse` accepts an async generator. I'll create one that calls the LLM streaming API and yields each token chunk. The LLM client lives in app state (initialized in lifespan) so it's not re-created per request. I'll also add a first-token timeout — if nothing arrives in 10 seconds, something is wrong."

**Core structure:**
```python
from fastapi.responses import StreamingResponse

async def token_generator(prompt: str):
    async with semaphore:
        async for chunk in client.messages.stream(
            model="claude-opus-4-6", max_tokens=1024,
            messages=[{"role": "user", "content": prompt}]
        ):
            if chunk.type == "content_block_delta":
                yield chunk.delta.text

@app.post("/stream")
async def stream_endpoint(request: PromptRequest):
    return StreamingResponse(
        token_generator(request.prompt),
        media_type="text/event-stream",
    )
```

---

#### Card S2 — "Consume an SSE / event stream and process events"

> *"Write a client that connects to a Server-Sent Events endpoint and processes each event as it arrives."*

| Dimension | Answer | Why |
|---|---|---|
| Q1 Type | **Streaming** | Events arrive over time |
| Q2 Error | **Resilient with reconnect** | SSE connections drop; must reconnect |
| Q3 Concurrency | **Single stream** (or semaphore if multiple) | |
| Q4 Timeouts | **Connection timeout + idle timeout** | Detect dead connections |
| Q5 Results | **Process as they arrive** | Yield each event |
| Q6 Resources | **Shared aiohttp session** | |
| Q7 Blocking | **No** | |

**Patterns:** `aiohttp` + `async for line in response.content` + reconnect loop

**What to say:**
> "SSE is a long-lived HTTP connection where the server sends `data:` lines. I'll use aiohttp with `response.content` async iteration to read lines as they arrive. I'll wrap the whole thing in a reconnect loop with exponential backoff — SSE connections drop and must reconnect."

---

#### Card S3 — "WebSocket — build a real-time chat/notification system"

> *"Build a WebSocket server where multiple clients can connect and receive real-time messages."*

| Dimension | Answer | Why |
|---|---|---|
| Q1 Type | **Streaming (bidirectional)** | Persistent connections, messages both ways |
| Q2 Error | **Per-connection** | One client disconnect shouldn't affect others |
| Q3 Concurrency | **One task per connection** | Each connection is its own coroutine |
| Q4 Timeouts | **Heartbeat / ping timeout** | Detect dead connections |
| Q5 Results | **Push as they arrive** | Broadcast to subscribers |
| Q6 Resources | **Connection registry** (shared set of active connections) | |
| Q7 Blocking | **No** | FastAPI/websockets are async |

**Patterns:** FastAPI WebSocket + `asyncio.create_task` per connection + shared connection set + broadcast with `gather`

**What to say:**
> "Each WebSocket connection becomes its own long-running coroutine. I'll keep a set of active connections and broadcast by gathering `send()` calls across all of them. When a client disconnects (exception), I remove them from the set. A periodic ping task detects stale connections."

---

### PIPELINE SCENARIOS

---

#### Card P1 — "Scrape pages → extract text → summarize with LLM"

> *"Write a pipeline that fetches 200 web pages, extracts the text, and summarizes each with an LLM."*

| Dimension | Answer | Why |
|---|---|---|
| Q1 Type | **Pipeline** (3 stages: fetch → extract → summarize) | Each stage feeds the next |
| Q2 Error | **Resilient** | One bad page shouldn't stop the rest |
| Q3 Concurrency | **Semaphore per stage**: fetch=20, LLM=10 | Different limits for HTTP vs LLM |
| Q4 Timeouts | **Per-stage timeouts** | HTTP: 10s, LLM: 30s |
| Q5 Results | **All at end** (or stream to file) | |
| Q6 Resources | **Shared aiohttp session** | |
| Q7 Blocking | **Yes — HTML parsing (BeautifulSoup)** | → `run_in_executor` |

**Patterns:** Two `Queue`s connecting 3 stage pools + `Semaphore` per stage + `run_in_executor` for parsing

**What to say:**
> "Three stages with different concurrency profiles: fetch is network-limited (20 concurrent), parsing is CPU-bound (run in thread pool), and LLM summarization is rate-limited (10 concurrent). I'll connect them with two `Queue`s so each stage runs at its own pace with backpressure. This prevents the fast fetchers from overwhelming the LLM stage."

**Core structure:**
```python
fetch_queue: asyncio.Queue = asyncio.Queue(maxsize=50)
llm_queue: asyncio.Queue = asyncio.Queue(maxsize=20)

# Stage 1: Fetchers fill fetch_queue
# Stage 2: Parsers read fetch_queue, write llm_queue (run_in_executor for CPU)
# Stage 3: LLM workers read llm_queue, write results
```

---

#### Card P2 — "Read from queue → enrich with API → write to DB"

> *"Build a worker that reads jobs from a message queue, enriches each with an external API call, and writes to the database."*

| Dimension | Answer | Why |
|---|---|---|
| Q1 Type | **Pipeline** (read → enrich → write) | |
| Q2 Error | **Retry then dead-letter** | Failed enrichments should retry; persistent failures go to DLQ |
| Q3 Concurrency | **Semaphore(10) on API** + **Semaphore(20) on DB** | Different limits per resource |
| Q4 Timeouts | **Per-call** | API: 15s, DB: 5s |
| Q5 Results | **Streaming (write as processed)** | Don't hold everything in memory |
| Q6 Resources | **DB connection pool + async HTTP session** | |
| Q7 Blocking | **Depends on DB driver** | asyncpg=native async; psycopg2=ThreadPoolExecutor |

**Patterns:** `asyncio.Queue` + consumer workers + `retry_with_backoff` + `Semaphore` per resource + async context managers

**What to say:**
> "I'll model this as a worker pool — a configurable number of consumer coroutines reading from an `asyncio.Queue`. Each consumer: fetches from API (with retry + semaphore), then writes to DB (with its own semaphore). The queue provides backpressure — producers block if workers fall behind. Errors after max retries log to a dead-letter record."

---

#### Card P3 — "Ingest CSV → transform → write to data warehouse"

> *"Process a 1M row CSV, apply transformations, and write batches to Redshift."*

| Dimension | Answer | Why |
|---|---|---|
| Q1 Type | **Pipeline** (read → transform → batch write) | |
| Q2 Error | **Resilient + checkpoint** | Large file; don't restart from zero on failure |
| Q3 Concurrency | **Batch writes only** (transform is CPU-bound, not I/O) | |
| Q4 Timeouts | **DB write timeout** | |
| Q5 Results | **Streaming** | Write batches as they fill |
| Q6 Resources | **DB connection pool** | |
| Q7 Blocking | **Yes — CSV parsing + transforms** | → `ProcessPoolExecutor` for CPU-heavy transforms |

**Patterns:** Async file reader → `asyncio.Queue` → batch accumulator → `run_in_executor` (transforms) → batch DB writes

**What to say:**
> "Memory is the main constraint at 1M rows — I can't load it all. I'll stream the CSV in chunks, transform in a process pool (CPU-bound), and batch-write to Redshift with a flush every N rows or on timeout. A checkpoint file tracks the last committed row so we can resume after failure."

---

### API SERVER SCENARIOS

---

#### Card A1 — "FastAPI batch inference endpoint"

> *"Build a REST endpoint that accepts a list of prompts and returns LLM responses for all of them."*

| Dimension | Answer | Why |
|---|---|---|
| Q1 Type | **API Server + Batch inside handler** | REST wrapping a batch operation |
| Q2 Error | **Resilient** | Return partial results if some prompts fail |
| Q3 Concurrency | **Semaphore(10) inside handler** | LLM rate limit |
| Q4 Timeouts | **Per-call (30s) + request-level (60s)** | Both needed |
| Q5 Results | **All at end** | HTTP response is one payload |
| Q6 Resources | **LLM client in app.state (lifespan)** | Don't init per request |
| Q7 Blocking | **No** | Async SDK |

**Patterns:** FastAPI `async def` endpoint + lifespan for client init + `Semaphore` + `gather(return_exceptions=True)` + `wait_for`

**What to say:**
> "The endpoint is `async def`, the LLM client is initialized once in `lifespan` and stored in `app.state`. Inside the handler, I fan out to all prompts with `gather`, guarded by a `Semaphore(10)` and per-call `wait_for(30s)` timeout. I return partial results if some fail rather than 500ing the whole request."

---

#### Card A2 — "Endpoint with fire-and-forget side effects"

> *"When a user submits a form, save it to DB and send a welcome email, but don't make the user wait for the email."*

| Dimension | Answer | Why |
|---|---|---|
| Q1 Type | **API Server + background task** | Response is immediate; email is async side effect |
| Q2 Error | **Independent** | Email failure shouldn't fail the DB write |
| Q3 Concurrency | **N/A** | Single operations |
| Q4 Timeouts | **DB write timeout** (inline); email has own retry logic | |
| Q5 Results | **Return immediately** | Don't block on email |
| Q6 Resources | **DB pool in app.state** | |
| Q7 Blocking | **Depends on email library** | Use aiosmtplib or thread executor |

**Patterns:** FastAPI `BackgroundTasks` + `async def` handler + lifespan

**What to say:**
> "FastAPI's `BackgroundTasks` runs the email function after the response is sent — the user gets their `200 OK` immediately. The DB write happens inline (we need it to succeed before returning). If the email fails, it logs the error but doesn't affect the user's experience."

**Core structure:**
```python
@app.post("/submit")
async def submit(form: FormData, background_tasks: BackgroundTasks):
    user = await db.save_user(form)
    background_tasks.add_task(send_welcome_email, user.email)
    return {"status": "created", "id": user.id}
```

---

#### Card A3 — "Health check + readiness endpoint"

> *"Add health and readiness checks to the service."*

| Dimension | Answer | Why |
|---|---|---|
| Q1 Type | **API Server** | Simple endpoints |
| Q2 Error | **Strict** | Readiness must check all dependencies |
| Q3 Concurrency | **gather** to check all deps in parallel | |
| Q4 Timeouts | **Short (2s)** | Health checks must be fast |
| Q5 Results | **All at end** | Report all statuses |
| Q6 Resources | **Shared clients** | Reuse existing connections |
| Q7 Blocking | **No** | |

**What to say:**
> "Two endpoints: `/health` is a trivial always-200 (liveness). `/ready` checks actual dependencies — DB ping, external API reachability — all in parallel with `gather` and a 2-second timeout. Returns 503 if any dependency is unhealthy."

```python
@app.get("/health")
async def health():
    return {"status": "ok"}

@app.get("/ready")
async def ready():
    results = await asyncio.gather(
        asyncio.wait_for(db.ping(), timeout=2.0),
        asyncio.wait_for(cache.ping(), timeout=2.0),
        return_exceptions=True,
    )
    if any(isinstance(r, Exception) for r in results):
        raise HTTPException(status_code=503, detail="Dependency unhealthy")
    return {"status": "ready"}
```

---

### MIXED / ADVANCED SCENARIOS

---

#### Card M1 — "Resilient data pipeline with rate limits and retries"

> *"Build a production pipeline that processes 10k items with retry logic, rate limiting, and graceful shutdown."*

| Dimension | Answer | Why |
|---|---|---|
| Q1 Type | **Batch + Pipeline** | Fan-out to process, pipeline stages |
| Q2 Error | **Retry (3x)** then **Resilient** (collect failures) | Retry per item; don't abort batch on exhausted retries |
| Q3 Concurrency | **Semaphore(20)** | Rate limit on external API |
| Q4 Timeouts | **Per-call (30s)** | Each API call has a deadline |
| Q5 Results | **All at end** (write to output file as processed) | |
| Q6 Resources | **Shared HTTP session** + graceful shutdown handler | |
| Q7 Blocking | **Maybe** | If transforms are CPU-bound |

**Patterns:** `Semaphore` + `retry_with_backoff` + `gather(return_exceptions=True)` + `wait_for` + graceful shutdown (§18)

**What to say:**
> "Three layers of robustness: per-call timeout (`wait_for`), per-item retry with backoff (`retry_with_backoff`), and overall resilience (`gather(return_exceptions=True)`) so exhausted retries produce error records rather than killing the run. The Semaphore prevents API floods. On SIGTERM, the shutdown handler lets in-flight calls finish before exiting."

**Full pattern composition:**
```python
semaphore = asyncio.Semaphore(20)

async def process_item(item):
    async with semaphore:
        return await retry_with_backoff(
            lambda: asyncio.wait_for(call_api(item), timeout=30.0),
            max_retries=3,
            base_delay=1.0,
        )

results = await asyncio.gather(
    *[process_item(i) for i in items],
    return_exceptions=True,
)
```

---

#### Card M2 — "Multi-provider LLM gateway with fallback"

> *"Build a service that tries the primary LLM provider, falls back to secondary if it fails or is slow."*

| Dimension | Answer | Why |
|---|---|---|
| Q1 Type | **Batch (race with fallback)** | Try primary, fall back on timeout/error |
| Q2 Error | **Strict on primary, Resilient overall** | Primary failure triggers fallback |
| Q3 Concurrency | **Separate Semaphore per provider** | Each has its own rate limit |
| Q4 Timeouts | **Primary: 5s, secondary: 15s** | Short primary timeout triggers fast fallback |
| Q5 Results | **First successful** | Return whichever provider responds |
| Q6 Resources | **Clients per provider in app.state** | |
| Q7 Blocking | **No** | |

**Patterns:** `wait_for` + `asyncio.wait(FIRST_COMPLETED)` OR sequential try/except + `create_task`

**What to say:**
> "Two strategies: (1) Sequential — try primary with a 5s timeout, catch TimeoutError/exception, then try secondary. Simple but adds latency on fallback. (2) Parallel hedging — fire both immediately, take the first success, cancel the other. I'll choose based on whether the secondary provider charges per request — if yes, sequential is more economical."

---

#### Card M3 — "High-throughput event processor"

> *"Build a worker that consumes events from a queue, applies ML inference, and writes results — must handle 1k events/sec."*

| Dimension | Answer | Why |
|---|---|---|
| Q1 Type | **Pipeline** (consume → infer → write) | |
| Q2 Error | **Resilient + dead letter** | |
| Q3 Concurrency | **Queue(maxsize=100)** + worker pool | Backpressure critical at high throughput |
| Q4 Timeouts | **Inference timeout** | |
| Q5 Results | **Stream (write as processed)** | |
| Q6 Resources | **DB pool + model loaded once** | Don't reload model per event |
| Q7 Blocking | **Yes — ML inference** | → `ProcessPoolExecutor` for CPU-bound inference |

**Patterns:** `asyncio.Queue` + worker pool + `ProcessPoolExecutor` + `run_in_executor` + graceful shutdown

**What to say:**
> "At 1k/sec, the bottleneck will be ML inference — CPU-bound. I'll load the model once in the main process, then offload inference to a `ProcessPoolExecutor`. The event consumer is async (queue read is I/O), inference runs in the process pool, and DB writes are async (asyncpg). A bounded queue with `maxsize=100` provides backpressure if inference falls behind."

---

## Part 4 — "What to Say" Scripts

Use these as templates for vocalizing your approach before writing code.

### Batch + Semaphore + gather
> "This is a batch fan-out. I'll use `gather` to run all N tasks concurrently, with a `Semaphore` to cap at [N] concurrent calls — [reason for limit]. I'll use `return_exceptions=True` so one failure doesn't abort the batch, and add a per-call `wait_for` timeout to prevent hangs."

### Streaming
> "This is a streaming problem — data arrives incrementally and we want to process/forward each chunk as it arrives. I'll use an async generator with `async for` to consume the stream, yielding chunks to the caller. [For FastAPI: I'll wrap it in a `StreamingResponse`.]"

### Pipeline with Queue
> "This is a multi-stage pipeline with different concurrency profiles per stage. I'll connect stages with `asyncio.Queue` — the queue size provides backpressure so fast stages don't overwhelm slow ones. Stage [N] runs in [executor] because [reason]."

### Race / First-wins
> "I want the fastest response, so I'll fire all providers concurrently and use `asyncio.wait(FIRST_COMPLETED)` to take the winner. The losers get cancelled to avoid wasting API calls."

### Strict / TaskGroup
> "All N components are required for a valid result — if any one fails, I don't want partial data. I'll use `TaskGroup` which automatically cancels all siblings when one raises."

### API Server + Background
> "The response should be immediate — the user doesn't wait for [side effect]. I'll do the critical DB write inline (awaited), then hand the email/notification off to `BackgroundTasks` so it runs after the HTTP response is sent."

---

## Part 5 — Quick Reference: Pattern → When

| Pattern | Use when |
|---|---|
| `gather(*tasks)` | N independent tasks, need all results, any failure aborts |
| `gather(*tasks, return_exceptions=True)` | N independent tasks, keep running on failure, collect all |
| `asyncio.TaskGroup` | N tasks that are all required; one failure = cancel all |
| `create_task()` | Fire-and-forget; start task without immediately awaiting |
| `Semaphore(N)` | Cap concurrent access to a shared resource (API, DB, socket) |
| `Queue(maxsize=N)` | Producer-consumer with backpressure; decouple stages |
| `wait_for(coro, timeout)` | Single operation must complete within a deadline |
| `wait(FIRST_COMPLETED)` | Race multiple tasks; act on first result; cancel rest |
| `retry_with_backoff` | Transient failures (network, rate limit, flaky API) |
| `run_in_executor` | Blocking code (sync library, CPU work) in async context |
| Async context manager | Resource with setup/teardown (connection, session, file) |
| FastAPI lifespan | App-level startup (init clients) and shutdown (flush, close) |
| `BackgroundTasks` | Fire-and-forget after HTTP response is sent |
| Async generator + `async for` | Stream data incrementally (LLM tokens, pagination, events) |
| Graceful shutdown (§18) | Long-running service; cancel tasks cleanly on SIGTERM |

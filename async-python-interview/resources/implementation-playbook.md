# Async Python Patterns — Implementation Playbook

Complete, runnable code patterns. Every sample works standalone with standard library + common packages.

---

## Table of Contents

1. [Core Fundamentals](#1-core-fundamentals)
2. [Concurrent Execution with gather()](#2-concurrent-execution-with-gather)
3. [Task Creation and Management](#3-task-creation-and-management)
4. [Error Handling in Async Code](#4-error-handling-in-async-code)
5. [Timeouts and Cancellation](#5-timeouts-and-cancellation)
6. [Async Context Managers](#6-async-context-managers)
7. [Async Iterators and Generators](#7-async-iterators-and-generators)
8. [Producer-Consumer with Queue](#8-producer-consumer-with-queue)
9. [Semaphore for Rate Limiting](#9-semaphore-for-rate-limiting)
10. [Async Locks and Synchronization](#10-async-locks-and-synchronization)
11. [FastAPI Async Endpoints](#11-fastapi-async-endpoints)
12. [Concurrent LLM API Calls](#12-concurrent-llm-api-calls)
13. [Async HTTP with aiohttp](#13-async-http-with-aiohttp)
13b. [Retry with Exponential Backoff](#13b-retry-with-exponential-backoff)
14. [TaskGroup — Structured Concurrency (Python 3.11+)](#14-taskgroup--structured-concurrency-python-311)
15. [asyncio.wait() — First Completed](#15-asynciowait--first-completed)
16. [Streaming LLM Responses](#16-streaming-llm-responses)
17. [Combining Sync + Async (run_in_executor)](#17-combining-sync--async-run_in_executor)
18. [Graceful Shutdown](#18-graceful-shutdown)
19. [Common Pitfalls and Fixes](#19-common-pitfalls-and-fixes)
20. [Testing Async Code](#20-testing-async-code)

---

## 1. Core Fundamentals

**Explain it**: asyncio uses a single-threaded event loop. `async def` defines a coroutine. `await` yields control back to the event loop, allowing other tasks to run while waiting for I/O.

```python
import asyncio

async def fetch_data(url: str) -> dict:
    """Simulate an async I/O operation."""
    await asyncio.sleep(1)  # Non-blocking wait (simulates network I/O)
    return {"url": url, "data": "result"}

async def main():
    result = await fetch_data("https://api.example.com/items")
    print(result)

# Entry point for Python 3.7+
asyncio.run(main())
```

**Key concept**: `asyncio.sleep(1)` vs `time.sleep(1)` — the former yields to the event loop, the latter blocks it entirely.

---

## 2. Concurrent Execution with gather()

**Explain it**: `asyncio.gather()` runs multiple coroutines concurrently and collects all results. Without it, awaiting sequentially would be no faster than sync code.

```python
import asyncio
import time
from typing import List

async def call_api(endpoint: str, delay: float) -> dict:
    """Simulate an API call with variable latency."""
    await asyncio.sleep(delay)
    return {"endpoint": endpoint, "latency_ms": delay * 1000}

async def main():
    start = time.perf_counter()

    # WRONG — sequential, takes 3 seconds total
    # r1 = await call_api("/users", 1.0)
    # r2 = await call_api("/orders", 1.0)
    # r3 = await call_api("/products", 1.0)

    # RIGHT — concurrent, takes ~1 second total
    results = await asyncio.gather(
        call_api("/users", 1.0),
        call_api("/orders", 1.0),
        call_api("/products", 1.0),
    )

    elapsed = time.perf_counter() - start
    print(f"Fetched {len(results)} endpoints in {elapsed:.2f}s")
    # Output: Fetched 3 endpoints in 1.00s

asyncio.run(main())
```

**When to use**: When you have N independent I/O operations and need all results before proceeding.

---

## 3. Task Creation and Management

**Explain it**: `create_task()` schedules a coroutine to run on the event loop immediately, without awaiting it. Use it for fire-and-forget work or when you want tasks to start while you do other work.

```python
import asyncio

async def background_worker(name: str, delay: float) -> str:
    print(f"[{name}] started")
    await asyncio.sleep(delay)
    print(f"[{name}] done")
    return f"result from {name}"

async def main():
    # Create tasks — they start immediately in the background
    task1 = asyncio.create_task(background_worker("Task-A", 2.0), name="task-a")
    task2 = asyncio.create_task(background_worker("Task-B", 1.0), name="task-b")

    print("Main: doing other work while tasks run...")
    await asyncio.sleep(0.5)

    # Await results when needed
    result1 = await task1
    result2 = await task2
    print(f"Results: {result1!r}, {result2!r}")

    # Cancel a task if needed
    task3 = asyncio.create_task(background_worker("Task-C", 10.0))
    await asyncio.sleep(0.1)
    task3.cancel()
    try:
        await task3
    except asyncio.CancelledError:
        print("Task-C was cancelled cleanly")

asyncio.run(main())
```

---

## 4. Error Handling in Async Code

**Explain it**: `gather()` by default raises on the first exception and cancels the rest. For resilient batch processing, use `return_exceptions=True` and filter results manually.

```python
import asyncio
from typing import List, Any

async def process_item(item_id: int) -> dict:
    """Might fail for some items."""
    await asyncio.sleep(0.1)
    if item_id % 3 == 0:
        raise ValueError(f"Item {item_id} is invalid")
    return {"id": item_id, "status": "ok"}

async def batch_process(item_ids: List[int]) -> dict:
    """Process all items, collecting both successes and failures."""
    tasks = [process_item(iid) for iid in item_ids]

    # return_exceptions=True prevents one failure from cancelling the rest
    raw_results = await asyncio.gather(*tasks, return_exceptions=True)

    successes = []
    failures = []
    for item_id, result in zip(item_ids, raw_results):
        if isinstance(result, Exception):
            failures.append({"id": item_id, "error": str(result)})
        else:
            successes.append(result)

    return {
        "processed": len(successes),
        "failed": len(failures),
        "successes": successes,
        "failures": failures,
    }

async def main():
    result = await batch_process(list(range(1, 10)))
    print(f"Success: {result['processed']}, Failed: {result['failed']}")

asyncio.run(main())
```

---

## 5. Timeouts and Cancellation

**Explain it**: `asyncio.wait_for()` wraps a coroutine with a timeout. If it doesn't complete in time, raises `asyncio.TimeoutError`. Always add timeouts to external API calls.

```python
import asyncio

async def slow_api_call(delay: float) -> str:
    await asyncio.sleep(delay)
    return "success"

async def with_timeout_example():
    # Single operation timeout
    try:
        result = await asyncio.wait_for(slow_api_call(5.0), timeout=2.0)
        print(f"Got: {result}")
    except asyncio.TimeoutError:
        print("Request timed out after 2s")

async def cancelable_background_task():
    """Long-running task that handles cancellation gracefully."""
    try:
        while True:
            print("Working...")
            await asyncio.sleep(1)
    except asyncio.CancelledError:
        # Always clean up resources here
        print("Graceful shutdown: closing connections...")
        raise  # Re-raise so the cancellation propagates

async def main():
    await with_timeout_example()

    # Demonstrate task cancellation
    task = asyncio.create_task(cancelable_background_task())
    await asyncio.sleep(2.5)
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        print("Task cancelled successfully")

asyncio.run(main())
```

---

## 6. Async Context Managers

**Explain it**: Resources that need async setup/teardown (DB connections, HTTP sessions) implement `__aenter__`/`__aexit__`. Use `async with` to guarantee cleanup even on errors.

```python
import asyncio
from typing import Optional, Any

class AsyncConnectionPool:
    """Async resource manager with connection pooling."""

    def __init__(self, dsn: str, pool_size: int = 5):
        self.dsn = dsn
        self.pool_size = pool_size
        self._pool: list = []
        self._semaphore: Optional[asyncio.Semaphore] = None

    async def __aenter__(self) -> "AsyncConnectionPool":
        print(f"Connecting to {self.dsn}")
        await asyncio.sleep(0.1)  # Simulate connection setup
        self._semaphore = asyncio.Semaphore(self.pool_size)
        self._pool = [f"conn-{i}" for i in range(self.pool_size)]
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        print("Closing all connections")
        await asyncio.sleep(0.05)  # Simulate cleanup
        self._pool.clear()

    async def execute(self, query: str) -> Any:
        async with self._semaphore:  # Limit concurrency within the pool
            conn = self._pool[0]  # Simplified: grab first available
            await asyncio.sleep(0.1)
            return {"conn": conn, "result": f"rows from: {query}"}

async def main():
    async with AsyncConnectionPool("postgresql://localhost/mydb", pool_size=3) as pool:
        # Concurrent queries within the pool
        results = await asyncio.gather(
            pool.execute("SELECT * FROM users"),
            pool.execute("SELECT * FROM orders"),
        )
        for r in results:
            print(r)

asyncio.run(main())
```

---

## 7. Async Iterators and Generators

**Explain it**: `async def` with `yield` creates an async generator. Use `async for` to consume it. Great for streaming data (API pagination, file reading, LLM token streams).

```python
import asyncio
from typing import AsyncIterator

async def paginated_api(base_url: str, max_pages: int) -> AsyncIterator[dict]:
    """Async generator for paginated API results."""
    for page in range(1, max_pages + 1):
        await asyncio.sleep(0.1)  # Simulate API call
        yield {
            "page": page,
            "items": [f"item_{page}_{i}" for i in range(3)],
            "has_next": page < max_pages,
        }

async def token_stream(text: str) -> AsyncIterator[str]:
    """Simulate streaming token output from an LLM."""
    for token in text.split():
        await asyncio.sleep(0.05)  # Simulate token generation latency
        yield token

async def main():
    # Consume paginated results
    all_items = []
    async for page_data in paginated_api("https://api.example.com", max_pages=3):
        all_items.extend(page_data["items"])
        print(f"Page {page_data['page']}: {len(page_data['items'])} items")

    # Stream tokens and print as they arrive
    print("\nStreaming LLM output: ", end="", flush=True)
    async for token in token_stream("The quick brown fox jumps over the lazy dog"):
        print(token, end=" ", flush=True)
    print()

asyncio.run(main())
```

---

## 8. Producer-Consumer with Queue

**Explain it**: `asyncio.Queue` decouples producers from consumers. Producers put items; consumers get and process them. Use `maxsize` for backpressure, `None` sentinel to signal completion.

```python
import asyncio
from asyncio import Queue
from typing import List

async def producer(queue: Queue, items: List[str], producer_id: int):
    """Producer that enqueues work items."""
    for item in items:
        await queue.put(item)
        print(f"Producer-{producer_id} enqueued: {item}")
        await asyncio.sleep(0.1)

async def consumer(queue: Queue, consumer_id: int, results: list):
    """Consumer that processes items from the queue."""
    while True:
        item = await queue.get()
        if item is None:  # Poison pill — signal to stop
            queue.task_done()
            break
        try:
            await asyncio.sleep(0.2)  # Simulate processing
            results.append(f"consumer-{consumer_id} processed {item}")
            print(f"Consumer-{consumer_id} processed: {item}")
        finally:
            queue.task_done()

async def main():
    queue: Queue = Queue(maxsize=5)  # Backpressure: blocks producer if full
    results = []

    # Start producers
    producers = [
        asyncio.create_task(producer(queue, [f"task-{i}-{j}" for j in range(3)], i))
        for i in range(2)
    ]

    # Start consumers
    num_consumers = 3
    consumers = [
        asyncio.create_task(consumer(queue, i, results))
        for i in range(num_consumers)
    ]

    # Wait for all producers to finish
    await asyncio.gather(*producers)

    # Send one poison pill per consumer
    for _ in range(num_consumers):
        await queue.put(None)

    # Wait for all items to be processed
    await queue.join()
    await asyncio.gather(*consumers)

    print(f"\nTotal processed: {len(results)}")

asyncio.run(main())
```

---

## 9. Semaphore for Rate Limiting

**Explain it**: `asyncio.Semaphore(N)` limits concurrent operations to N at a time. Essential for LLM APIs and external services that have rate limits.

```python
import asyncio
import time
from typing import List

async def call_llm_api(prompt: str, semaphore: asyncio.Semaphore) -> dict:
    """Simulate LLM API call with rate limiting."""
    async with semaphore:  # Only N calls run concurrently
        print(f"Calling LLM for: {prompt[:30]}...")
        await asyncio.sleep(0.5)  # Simulate API latency
        return {
            "prompt": prompt,
            "response": f"LLM response to: {prompt}",
            "tokens": 150,
        }

async def batch_llm_requests(
    prompts: List[str],
    max_concurrent: int = 5,
) -> List[dict]:
    """
    Process many LLM requests concurrently while respecting rate limits.
    Pattern: semaphore + gather + return_exceptions.
    """
    semaphore = asyncio.Semaphore(max_concurrent)
    tasks = [call_llm_api(p, semaphore) for p in prompts]

    start = time.perf_counter()
    results = await asyncio.gather(*tasks, return_exceptions=True)
    elapsed = time.perf_counter() - start

    successes = [r for r in results if not isinstance(r, Exception)]
    failures = [r for r in results if isinstance(r, Exception)]

    print(f"\nCompleted {len(prompts)} requests in {elapsed:.2f}s")
    print(f"Success: {len(successes)}, Failed: {len(failures)}")
    return successes

async def main():
    prompts = [f"Explain concept #{i} in one sentence" for i in range(20)]
    results = await batch_llm_requests(prompts, max_concurrent=5)
    print(f"Total responses: {len(results)}")

asyncio.run(main())
```

---

## 10. Async Locks and Synchronization

**Explain it**: `asyncio.Lock` prevents race conditions when multiple coroutines share mutable state. Unlike `threading.Lock`, it's non-blocking — it yields to the event loop while waiting.

```python
import asyncio
from typing import Dict

class AsyncCache:
    """Thread-safe async cache with lock protection."""

    def __init__(self):
        self._data: Dict[str, str] = {}
        self._lock = asyncio.Lock()
        self._fetch_count = 0

    async def get(self, key: str) -> str:
        async with self._lock:
            if key in self._data:
                return self._data[key]

        # Fetch outside the lock (expensive I/O shouldn't block others)
        value = await self._fetch(key)

        async with self._lock:
            # Double-check after re-acquiring lock
            if key not in self._data:
                self._data[key] = value
            return self._data[key]

    async def _fetch(self, key: str) -> str:
        await asyncio.sleep(0.2)  # Simulate DB/API call
        self._fetch_count += 1
        return f"value_for_{key}"

async def main():
    cache = AsyncCache()

    # Concurrent access to same key — should only fetch once
    results = await asyncio.gather(
        cache.get("user:123"),
        cache.get("user:123"),
        cache.get("user:456"),
        cache.get("user:123"),
    )
    print(f"Results: {results}")
    print(f"Actual fetches made: {cache._fetch_count}")  # Should be 2, not 4

asyncio.run(main())
```

---

## 11. FastAPI Async Endpoints

**Explain it**: FastAPI is built on asyncio. Mark endpoints `async def` for I/O-bound handlers. Use `BackgroundTasks` for work that shouldn't block the response. Use `lifespan` for startup/shutdown.

```python
from fastapi import FastAPI, BackgroundTasks, HTTPException
from contextlib import asynccontextmanager
from pydantic import BaseModel
from typing import List, Optional
import asyncio

# --- Lifespan: async startup/shutdown ---
@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup: initialize shared resources
    print("Starting up: connecting to DB and LLM client...")
    app.state.db_pool = {"connected": True}  # Replace with real async pool
    app.state.request_count = 0
    yield
    # Shutdown: clean up resources
    print("Shutting down: closing connections...")
    app.state.db_pool = None

app = FastAPI(lifespan=lifespan)

# --- Models ---
class PromptRequest(BaseModel):
    prompts: List[str]
    max_concurrent: int = 5

class BatchResponse(BaseModel):
    results: List[dict]
    total: int
    failed: int

# --- Simulated async LLM call ---
async def call_llm(prompt: str, semaphore: asyncio.Semaphore) -> dict:
    async with semaphore:
        await asyncio.sleep(0.3)  # Simulate LLM latency
        return {"prompt": prompt, "response": f"Answer to: {prompt}"}

# --- Endpoints ---
@app.get("/health")
async def health():
    return {"status": "ok"}

@app.post("/batch-inference", response_model=BatchResponse)
async def batch_inference(request: PromptRequest):
    """Batch LLM inference with concurrency control."""
    if not request.prompts:
        raise HTTPException(status_code=400, detail="No prompts provided")

    semaphore = asyncio.Semaphore(request.max_concurrent)
    tasks = [call_llm(p, semaphore) for p in request.prompts]
    raw = await asyncio.gather(*tasks, return_exceptions=True)

    successes = [r for r in raw if not isinstance(r, Exception)]
    failures = [r for r in raw if isinstance(r, Exception)]

    return BatchResponse(
        results=successes,
        total=len(request.prompts),
        failed=len(failures),
    )

async def send_notification(event: str):
    """Background task — runs after response is sent."""
    await asyncio.sleep(0.5)
    print(f"Notification sent: {event}")

@app.post("/process")
async def process_with_background(
    item_id: int,
    background_tasks: BackgroundTasks,
):
    """Return immediately; run notification in background."""
    background_tasks.add_task(send_notification, f"processed item {item_id}")
    return {"item_id": item_id, "status": "accepted"}

# Run with: uvicorn script:app --reload
```

---

## 12. Concurrent LLM API Calls

**Explain it**: Batch multiple LLM requests with rate limiting. Works with Anthropic, OpenAI, or any async-compatible client.

```python
import asyncio
import time
from dataclasses import dataclass, field
from typing import List, Optional

@dataclass
class LLMResult:
    prompt: str
    response: Optional[str] = None
    error: Optional[str] = None
    latency_ms: float = 0.0

async def call_anthropic(
    prompt: str,
    semaphore: asyncio.Semaphore,
    timeout: float = 30.0,
) -> LLMResult:
    """
    Single async LLM call with semaphore + timeout.
    Replace the body with: client.messages.create(...)
    """
    start = time.perf_counter()
    async with semaphore:
        try:
            result = await asyncio.wait_for(
                _simulate_anthropic_call(prompt),
                timeout=timeout,
            )
            latency = (time.perf_counter() - start) * 1000
            return LLMResult(prompt=prompt, response=result, latency_ms=latency)
        except asyncio.TimeoutError:
            return LLMResult(prompt=prompt, error="timeout", latency_ms=timeout * 1000)
        except Exception as e:
            return LLMResult(prompt=prompt, error=str(e))

async def _simulate_anthropic_call(prompt: str) -> str:
    """Replace with: await client.messages.create(model=..., messages=[...])"""
    await asyncio.sleep(0.4)
    return f"Claude says: {prompt[:20]}..."

async def batch_inference(
    prompts: List[str],
    max_concurrent: int = 10,
    timeout_per_call: float = 30.0,
) -> List[LLMResult]:
    """
    Production-grade batch inference:
    - Semaphore caps concurrent API calls
    - Per-call timeout prevents hanging
    - return_exceptions captures all results
    """
    semaphore = asyncio.Semaphore(max_concurrent)
    tasks = [call_anthropic(p, semaphore, timeout_per_call) for p in prompts]

    start = time.perf_counter()
    results: List[LLMResult] = await asyncio.gather(*tasks)
    elapsed = time.perf_counter() - start

    successes = [r for r in results if r.error is None]
    failures = [r for r in results if r.error is not None]
    avg_latency = sum(r.latency_ms for r in successes) / len(successes) if successes else 0

    print(f"Batch complete: {len(prompts)} prompts in {elapsed:.2f}s")
    print(f"  Success: {len(successes)}, Failed: {len(failures)}")
    print(f"  Avg latency: {avg_latency:.0f}ms")

    return results

async def main():
    prompts = [f"Summarize topic {i}" for i in range(25)]
    results = await batch_inference(prompts, max_concurrent=8)
    for r in results[:3]:
        print(r)

asyncio.run(main())
```

---

## 13. Async HTTP with aiohttp

**Explain it**: `aiohttp.ClientSession` is the async equivalent of `requests.Session`. Reuse one session across calls (don't create one per request). Use `TCPConnector` to cap connections.

```python
import asyncio
import aiohttp
from typing import List, Dict

async def fetch(
    session: aiohttp.ClientSession,
    url: str,
    semaphore: asyncio.Semaphore,
) -> Dict:
    async with semaphore:
        try:
            async with session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                data = await resp.json()
                return {"url": url, "status": resp.status, "data": data}
        except aiohttp.ClientError as e:
            return {"url": url, "error": str(e)}

async def fetch_all(urls: List[str], max_concurrent: int = 10) -> List[Dict]:
    connector = aiohttp.TCPConnector(limit=max_concurrent)
    semaphore = asyncio.Semaphore(max_concurrent)

    async with aiohttp.ClientSession(connector=connector) as session:
        tasks = [fetch(session, url, semaphore) for url in urls]
        return await asyncio.gather(*tasks, return_exceptions=True)

async def main():
    urls = [f"https://jsonplaceholder.typicode.com/todos/{i}" for i in range(1, 11)]
    results = await fetch_all(urls, max_concurrent=5)
    for r in results:
        print(r.get("status", r.get("error")), r.get("url"))

asyncio.run(main())
```

---

## 13b. Retry with Exponential Backoff

**Explain it**: Transient failures (rate limits, network blips, 503s) need automatic retry with increasing delays. Never retry infinitely — cap attempts and re-raise the final error.

```python
import asyncio
import random
from typing import Callable, TypeVar, Any

T = TypeVar("T")

async def retry_with_backoff(
    coro_fn: Callable[..., Any],
    *args,
    max_retries: int = 3,
    base_delay: float = 1.0,
    max_delay: float = 60.0,
    jitter: bool = True,
    retryable: tuple = (Exception,),
) -> Any:
    """
    Retry an async function with exponential backoff + optional jitter.

    Args:
        coro_fn: The async function to call (not the coroutine itself)
        *args: Arguments to pass to coro_fn
        max_retries: Maximum number of attempts (including the first)
        base_delay: Initial delay in seconds
        max_delay: Cap on delay (prevents infinite growth)
        jitter: Add randomness to avoid thundering herd
        retryable: Exception types that trigger a retry
    """
    last_exc = None
    for attempt in range(max_retries):
        try:
            return await coro_fn(*args)
        except retryable as exc:
            last_exc = exc
            if attempt == max_retries - 1:
                break  # Final attempt failed — re-raise below
            delay = min(base_delay * (2 ** attempt), max_delay)
            if jitter:
                delay *= (0.5 + random.random())  # 50–150% of computed delay
            print(f"Attempt {attempt + 1} failed: {exc}. Retrying in {delay:.2f}s...")
            await asyncio.sleep(delay)
    raise last_exc

# --- Usage: wrap any async function ---

async def flaky_api_call(item_id: int) -> dict:
    """Simulates an API that fails ~40% of the time."""
    await asyncio.sleep(0.1)
    if random.random() < 0.4:
        raise ValueError(f"Transient error for item {item_id}")
    return {"id": item_id, "status": "ok"}

async def main():
    # Single call with retry
    result = await retry_with_backoff(
        flaky_api_call, 42,
        max_retries=4,
        base_delay=0.5,
        retryable=(ValueError,),
    )
    print(f"Result: {result}")

    # Batch with per-item retry + overall rate limit
    semaphore = asyncio.Semaphore(5)

    async def guarded_call(item_id: int) -> dict:
        async with semaphore:
            return await retry_with_backoff(
                flaky_api_call, item_id,
                max_retries=3,
                base_delay=0.2,
                retryable=(ValueError,),
            )

    results = await asyncio.gather(
        *[guarded_call(i) for i in range(20)],
        return_exceptions=True,
    )
    successes = [r for r in results if not isinstance(r, Exception)]
    print(f"Success: {len(successes)}/20")

asyncio.run(main())
```

**When to use**: Any external API call subject to transient failures — rate limit 429s, network timeouts, 503s. Combine with Semaphore for rate-limited services.

---

## 14. TaskGroup — Structured Concurrency (Python 3.11+)

**Explain it**: `TaskGroup` is the modern replacement for bare `gather()`. If any task raises, all others are automatically cancelled. Ensures no task leaks.

```python
import asyncio

async def fetch_component(name: str, delay: float) -> str:
    await asyncio.sleep(delay)
    return f"{name}: ready"

async def build_response() -> dict:
    """All tasks cancel automatically if one fails."""
    results = {}

    async with asyncio.TaskGroup() as tg:
        user_task = tg.create_task(fetch_component("user", 0.5))
        order_task = tg.create_task(fetch_component("orders", 0.3))
        prefs_task = tg.create_task(fetch_component("preferences", 0.4))
    # All three are guaranteed done here

    return {
        "user": user_task.result(),
        "orders": order_task.result(),
        "preferences": prefs_task.result(),
    }

async def main():
    response = await build_response()
    print(response)

asyncio.run(main())
```

---

## 15. asyncio.wait() — First Completed

**Explain it**: Use `asyncio.wait(FIRST_COMPLETED)` when you want to process results as they arrive (e.g., return the fastest LLM response from multiple providers).

```python
import asyncio
from typing import List

async def provider_call(name: str, delay: float) -> str:
    await asyncio.sleep(delay)
    return f"{name} responded in {delay}s"

async def race_providers(providers: List[tuple]) -> str:
    """Return the first successful response (LLM provider race)."""
    tasks = {
        asyncio.create_task(provider_call(name, delay)): name
        for name, delay in providers
    }

    done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)

    # Cancel the slower ones
    for task in pending:
        task.cancel()

    winner = done.pop()
    print(f"Winner: {tasks[winner]}")
    return winner.result()

async def process_as_completed(items: List[str]):
    """Process each result as soon as it's ready."""
    tasks = [provider_call(f"item-{i}", i * 0.1) for i, _ in enumerate(items)]
    pending = set(asyncio.create_task(t) for t in tasks)

    while pending:
        done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
        for task in done:
            print(f"Processed: {task.result()}")

async def main():
    result = await race_providers([
        ("Anthropic", 0.8),
        ("OpenAI", 0.5),
        ("Cohere", 1.2),
    ])
    print(f"First response: {result}")

asyncio.run(main())
```

---

## 16. Streaming LLM Responses

**Explain it**: LLM APIs support streaming — tokens arrive incrementally. Use `async for` to process each chunk as it arrives, enabling real-time UI updates.

```python
import asyncio
from typing import AsyncIterator

async def stream_llm_response(prompt: str) -> AsyncIterator[str]:
    """
    Async generator simulating LLM streaming.
    Replace with: async for chunk in client.messages.stream(...)
    """
    tokens = f"The answer to '{prompt}' is: streaming output token by token".split()
    for token in tokens:
        await asyncio.sleep(0.05)  # Simulate token generation delay
        yield token + " "

async def stream_to_console(prompt: str):
    """Stream tokens to console as they arrive."""
    print(f"Streaming response to: {prompt!r}")
    print("Response: ", end="", flush=True)
    async for token in stream_llm_response(prompt):
        print(token, end="", flush=True)
    print("\n[Stream complete]")

async def stream_and_collect(prompt: str) -> str:
    """Stream tokens and collect into final string."""
    chunks = []
    async for token in stream_llm_response(prompt):
        chunks.append(token)
    return "".join(chunks)

async def concurrent_streams(prompts: list) -> list:
    """Run multiple streams concurrently, collect all results."""
    tasks = [stream_and_collect(p) for p in prompts]
    return await asyncio.gather(*tasks)

async def main():
    await stream_to_console("What is asyncio?")
    result = await stream_and_collect("Explain Python concurrency")
    print(f"Collected {len(result)} chars")

asyncio.run(main())
```

---

## 17. Combining Sync + Async (run_in_executor)

**Explain it**: Blocking (CPU-bound or legacy sync) code must run in a thread/process pool via `loop.run_in_executor()`. Calling blocking code directly in `async def` freezes the event loop.

```python
import asyncio
import concurrent.futures
import time
from typing import List

def cpu_intensive_work(data: str) -> str:
    """Blocking CPU-bound function — cannot be awaited directly."""
    time.sleep(1)  # Simulate heavy computation
    return data.upper() + "_PROCESSED"

async def run_blocking_in_thread(data: str) -> str:
    """Safely run blocking code without freezing the event loop."""
    loop = asyncio.get_event_loop()
    # ThreadPoolExecutor: good for I/O-bound blocking (requests, file ops)
    # ProcessPoolExecutor: good for CPU-bound (ML inference, image processing)
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        result = await loop.run_in_executor(pool, cpu_intensive_work, data)
    return result

async def main():
    items = ["item_a", "item_b", "item_c", "item_d"]

    # Run CPU-bound tasks concurrently in thread pool
    start = time.perf_counter()
    results = await asyncio.gather(*[run_blocking_in_thread(i) for i in items])
    elapsed = time.perf_counter() - start

    print(f"Processed {len(results)} items in {elapsed:.2f}s")
    print(results)

asyncio.run(main())
```

---

## 18. Graceful Shutdown

**Explain it**: Long-running async services (servers, workers) must handle `SIGTERM`/`SIGINT` cleanly — cancel all running tasks, wait for cleanup, then exit. Without this, tasks get killed mid-operation.

```python
import asyncio
import signal
import logging
from typing import Set

logging.basicConfig(level=logging.INFO)
log = logging.getLogger(__name__)

class AsyncWorkerService:
    """
    Production-grade async service with graceful shutdown.
    Pattern: track all tasks, install signal handlers, cancel on shutdown.
    """

    def __init__(self):
        self._tasks: Set[asyncio.Task] = set()
        self._shutdown_event = asyncio.Event()

    def _register_signals(self, loop: asyncio.AbstractEventLoop) -> None:
        """Install SIGTERM and SIGINT handlers on Unix."""
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, self._handle_signal, sig)

    def _handle_signal(self, sig: signal.Signals) -> None:
        log.info(f"Received {sig.name}, initiating shutdown...")
        self._shutdown_event.set()

    def _track(self, coro) -> asyncio.Task:
        """Create a task and automatically remove it from the set when done."""
        task = asyncio.create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    async def _worker(self, worker_id: int) -> None:
        """Simulate a long-running worker."""
        log.info(f"Worker {worker_id} started")
        try:
            while not self._shutdown_event.is_set():
                await asyncio.sleep(1)  # Do real work here
                log.info(f"Worker {worker_id} tick")
        except asyncio.CancelledError:
            log.info(f"Worker {worker_id} cancelled — cleaning up")
            await asyncio.sleep(0.1)  # Simulate async cleanup (flush, close conn)
            raise  # Always re-raise CancelledError

    async def run(self, num_workers: int = 3) -> None:
        loop = asyncio.get_running_loop()
        self._register_signals(loop)

        # Start workers
        for i in range(num_workers):
            self._track(self._worker(i))

        log.info(f"Service running with {num_workers} workers. Press Ctrl+C to stop.")

        # Block until shutdown signal
        await self._shutdown_event.wait()

        log.info("Shutting down — cancelling all tasks...")
        for task in list(self._tasks):
            task.cancel()

        # Wait for all tasks to finish their cleanup
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)

        log.info("Shutdown complete.")

async def main():
    service = AsyncWorkerService()
    await service.run(num_workers=3)

asyncio.run(main())
```

**FastAPI graceful shutdown** (lifespan pattern):
```python
from contextlib import asynccontextmanager
from fastapi import FastAPI
import asyncio

background_tasks: set = set()

@asynccontextmanager
async def lifespan(app: FastAPI):
    # --- Startup ---
    task = asyncio.create_task(periodic_cleanup())
    background_tasks.add(task)
    yield
    # --- Shutdown --- (runs on SIGTERM/SIGINT)
    for t in background_tasks:
        t.cancel()
    await asyncio.gather(*background_tasks, return_exceptions=True)
    background_tasks.clear()

async def periodic_cleanup():
    while True:
        await asyncio.sleep(60)
        print("Running cleanup...")

app = FastAPI(lifespan=lifespan)
```

---

## 19. Common Pitfalls and Fixes

### Pitfall 1: Forgetting `await`
```python
# WRONG — returns a coroutine object, doesn't execute
result = fetch_data(url)

# RIGHT
result = await fetch_data(url)
```

### Pitfall 2: Blocking the Event Loop
```python
import time

# WRONG — time.sleep() blocks ALL tasks on the event loop
async def bad():
    time.sleep(2)

# RIGHT — asyncio.sleep() yields control to the event loop
async def good():
    await asyncio.sleep(2)
```

### Pitfall 3: Creating a new event loop inside an async function
```python
# WRONG — asyncio.run() inside async context creates nested loops
async def bad():
    asyncio.run(some_coroutine())  # RuntimeError!

# RIGHT — just await it
async def good():
    await some_coroutine()
```

### Pitfall 4: Not re-raising CancelledError
```python
# WRONG — swallows cancellation, task never actually stops
async def bad():
    try:
        await asyncio.sleep(10)
    except asyncio.CancelledError:
        pass  # NEVER do this

# RIGHT — clean up, then re-raise
async def good():
    try:
        await asyncio.sleep(10)
    except asyncio.CancelledError:
        print("Cleaning up...")
        raise  # Always re-raise CancelledError
```

### Pitfall 5: Sharing non-thread-safe objects across tasks
```python
# asyncio is single-threaded, so shared state is safe within coroutines
# But if you use run_in_executor (threads), use asyncio.Lock() for shared state
shared = []
lock = asyncio.Lock()

async def safe_append(item):
    async with lock:
        shared.append(item)
```

---

## 20. Testing Async Code

**Explain it**: Use `pytest-asyncio` to write async tests. Mark test functions with `@pytest.mark.asyncio`. Mock async functions with `AsyncMock`.

```python
import asyncio
import pytest
from unittest.mock import AsyncMock, patch

async def fetch_user(user_id: int) -> dict:
    await asyncio.sleep(0.1)
    return {"id": user_id, "name": "Alice"}

# --- Tests ---
@pytest.mark.asyncio
async def test_fetch_user():
    result = await fetch_user(1)
    assert result["id"] == 1
    assert result["name"] == "Alice"

@pytest.mark.asyncio
async def test_with_mock():
    """Mock async dependencies."""
    mock_fetch = AsyncMock(return_value={"id": 99, "name": "Mocked"})
    with patch("__main__.fetch_user", mock_fetch):
        result = await fetch_user(99)
    assert result["name"] == "Mocked"
    mock_fetch.assert_called_once_with(99)

@pytest.mark.asyncio
async def test_timeout():
    """Verify timeout behavior."""
    async def slow():
        await asyncio.sleep(10)

    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(slow(), timeout=0.1)

@pytest.mark.asyncio
async def test_concurrent_execution():
    """Verify tasks actually run concurrently."""
    import time

    async def timed_task(delay: float) -> float:
        start = time.perf_counter()
        await asyncio.sleep(delay)
        return time.perf_counter() - start

    start = time.perf_counter()
    results = await asyncio.gather(timed_task(0.2), timed_task(0.2), timed_task(0.2))
    total = time.perf_counter() - start

    # If concurrent: ~0.2s total; if sequential: ~0.6s
    assert total < 0.4, f"Tasks didn't run concurrently (took {total:.2f}s)"
```

---

## Quick Reference Card

```python
# Run async entry point
asyncio.run(main())

# Concurrent execution — wait for all
results = await asyncio.gather(coro1(), coro2(), coro3())

# Concurrent — collect errors instead of raising
results = await asyncio.gather(*tasks, return_exceptions=True)

# Background task
task = asyncio.create_task(coro())
task.cancel()  # Cancel if needed

# Rate limiting
sem = asyncio.Semaphore(5)
async with sem:
    await api_call()

# Timeout
result = await asyncio.wait_for(coro(), timeout=30.0)

# Queue (producer-consumer)
q: asyncio.Queue = asyncio.Queue(maxsize=10)
await q.put(item)
item = await q.get()
q.task_done()

# Lock
lock = asyncio.Lock()
async with lock:
    shared_state.update()

# Run blocking code in thread
loop = asyncio.get_event_loop()
result = await loop.run_in_executor(None, blocking_fn, arg)

# Structured concurrency (3.11+)
async with asyncio.TaskGroup() as tg:
    t1 = tg.create_task(coro1())
    t2 = tg.create_task(coro2())

# Stream with async generator
async def gen():
    for item in items:
        await asyncio.sleep(0)
        yield item

async for item in gen():
    process(item)
```

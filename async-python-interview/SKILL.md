---
name: async-python-patterns
description: "Expert async Python patterns covering asyncio, FastAPI, concurrent LLM API calls, streaming, pipelines, and production-grade patterns. ALWAYS use this skill when the user asks to: write async Python code, build FastAPI endpoints, batch API requests concurrently, use asyncio.gather/create_task/Semaphore/Queue, implement rate-limited concurrent HTTP calls, stream responses, handle async/await patterns, or design any concurrent Python application."
risk: safe
source: local
date_added: "2026-04-10"
---

# Async Python Patterns

Comprehensive async Python guidance covering asyncio fundamentals through production-grade patterns, FastAPI integration, concurrent API batching, and streaming.

## Use this skill when

- Writing any async/await Python code
- Building FastAPI endpoints with async handlers, background tasks, or lifespan events
- Batching LLM or external API calls concurrently (Anthropic, OpenAI, etc.)
- Implementing rate-limited concurrent HTTP requests with aiohttp
- Using asyncio primitives: `gather`, `create_task`, `Semaphore`, `Queue`, `Lock`, `wait_for`
- Choosing between `gather()` vs `create_task()` vs `TaskGroup` vs `Queue`
- Handling errors, timeouts, cancellation, and graceful shutdown in async code
- Streaming responses with async iteration
- Designing producer-consumer pipelines

## Do not use this skill when

- The task is purely CPU-bound with no I/O (use multiprocessing instead)
- A simple synchronous script is clearly sufficient

---

## Prerequisite Questions

**Before writing any code**, ask these questions to identify the right patterns. Ask them all at once in a numbered list — don't ask one by one.

```
Before I write the code, I have a few quick questions to pick the right async patterns:

1. **Type of work** — which best describes what this app does?
   a) Batch — run many similar tasks simultaneously (API calls, DB queries, file I/O)
   b) Streaming — process data as it arrives incrementally (LLM tokens, SSE, WebSocket)
   c) Pipeline — multi-stage: output of one stage feeds into the next (e.g. fetch → transform → store)
   d) API server — expose async HTTP endpoints (FastAPI/aiohttp)
   e) Mixed — combination of the above (describe)

2. **Error handling** — if one task fails, what should happen to the others?
   a) Keep running — other tasks continue, collect all results including errors
   b) Cancel all — one failure immediately cancels every other running task
   c) Retry — failed tasks retry with backoff before giving up

3. **Concurrency limits** — any constraints on how many things run at once?
   a) No limit — run everything concurrently
   b) Rate limit — cap to N concurrent operations (e.g. 10 API calls at a time)
   c) Backpressure — producers must slow down when consumers can't keep up
   d) Token bucket / sliding window — specific rate limiting algorithm

4. **Timeouts** — how should slow or stuck operations be handled?
   a) Per-task timeout — each individual operation has its own deadline
   b) Global timeout — the entire batch must finish within a time limit
   c) Both per-task and global
   d) No timeout needed

5. **Result collection** — how do you want results back?
   a) All at the end — wait for everything, then process together
   b) As they complete — process each result the moment it's ready
   c) Stream incrementally — yield results one by one as an async generator
   d) Race — return only the first successful result, cancel the rest

6. **Resource management** — any shared resources?
   a) Shared connection pool (DB, HTTP session) — needs lifecycle management
   b) Application startup/shutdown events (FastAPI lifespan)
   c) No special resource management needed

7. **Blocking code** — any sync/CPU-bound code that can't be awaited?
   a) CPU-bound (ML inference, image processing) → ProcessPoolExecutor
   b) Legacy sync library (requests, boto3 sync) → ThreadPoolExecutor
   c) Everything is natively async — no blocking code
```

---

## Pattern Selection Matrix

Map answers to the right pattern combination:

| Scenario | Patterns | Playbook sections |
|---|---|---|
| Batch + Keep running + Rate limit | `Semaphore` + `gather(return_exceptions=True)` | §2, §4, §9 |
| Batch + Cancel all + No limit | `TaskGroup` | §14 |
| Batch + Keep running + Process-as-complete | `Semaphore` + `wait(FIRST_COMPLETED)` loop | §9, §15 |
| Streaming + No limit | Async generators + `async for` | §7, §16 |
| Pipeline + Backpressure | `Queue(maxsize=N)` + producers + consumers | §8 |
| API server + Batch + Rate limit | FastAPI + `Semaphore` + `gather` | §11, §9 |
| Race — first result wins | `wait(FIRST_COMPLETED)` + cancel pending | §15 |
| Retry on failure | Exponential backoff wrapper | §13b |
| Any + Per-task timeout | `wait_for(coro, timeout=N)` wrapper | §5 |
| Any + Shared resources | Async context managers | §6 |
| Any + Blocking code | `run_in_executor(pool, fn, args)` | §17 |
| Any + Global timeout | `wait_for(gather(...), timeout=N)` | §5 |

---

## How to Build the Solution

1. **Ask all prerequisite questions** (above) in a single message before writing code.

2. **Map answers to patterns** using the matrix. Most real apps combine 2–4 patterns.

3. **Open `resources/implementation-playbook.md`** for complete runnable code of each pattern. Read only the sections you need.

4. **Compose patterns together** — the playbook shows each pattern in isolation; your job is to combine them. A typical production composition:
   ```
   FastAPI endpoint (§11)
     └── gather(return_exceptions=True) (§4)
           └── [Semaphore cap] (§9)
                 └── wait_for(api_call(), timeout=30) (§5)
                       └── retry_with_backoff() (§13b) [if retry=yes]
   ```

5. **Apply the production checklist** before finalizing.

---

## Production Checklist

Before delivering any async code, verify all that apply:

- [ ] **Error handling**: exceptions are caught and surfaced, not silently swallowed
- [ ] **Timeouts**: every external call has a deadline (`wait_for` or `ClientTimeout`)
- [ ] **Cancellation**: long-running tasks catch `CancelledError`, clean up, then re-raise
- [ ] **Resource cleanup**: connections/sessions are closed in `async with` blocks
- [ ] **Backpressure**: `Queue(maxsize=N)` prevents producers from outpacing consumers
- [ ] **Graceful shutdown**: `SIGTERM` handler cancels tasks and awaits their completion
- [ ] **Concurrency cap**: external APIs are guarded by `Semaphore`
- [ ] **Logging**: failures log context (which item failed, why) before being handled

---

## Resources

- `resources/async-python-scenarios-zh.md` — 中文详解：每个场景的深度解析、真实世界例子、7维度分析、完整代码、以及选择依据。包含9个章节，覆盖批处理、流式、管道、API服务、混合高级场景、常见陷阱。
- `resources/interview-handbook.md` — English scenario cards with instant 7-dimension classification for 15+ problem types, keyword recognition signals, decision flowchart, and "what to say" scripts.
- `resources/implementation-playbook.md` — Complete runnable code for all 21 patterns, organized by section number matching the matrix above.

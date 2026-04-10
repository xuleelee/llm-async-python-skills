"""Async batch LLM caller with concurrency cap and per-task timeouts.

Usage:
  - Call `batch_llm_calls(prompts, url, headers=..., concurrency=5, per_task_timeout=30)`
  - Returns list of responses (or Exception objects for failed tasks).

This implements the patterns: Semaphore + gather(return_exceptions=True) + wait_for.
"""
from __future__ import annotations

import asyncio
from concurrent.futures import ProcessPoolExecutor
from typing import Any, Callable, Dict, Iterable, List, Optional

import aiohttp


async def _fetch(session: aiohttp.ClientSession, url: str, prompt: str, headers: Optional[Dict[str, str]] = None) -> Any:
    async with session.post(url, json={"prompt": prompt}, headers=headers or {}) as resp:
        resp.raise_for_status()
        # try JSON, fall back to text
        try:
            return await resp.json()
        except Exception:
            return await resp.text()


async def batch_llm_calls(
    prompts: Iterable[str],
    url: str,
    headers: Optional[Dict[str, str]] = None,
    concurrency: int = 5,
    per_task_timeout: float = 30.0,
    cpu_bound_fn: Optional[Callable[[Any], Any]] = None,
    cpu_workers: Optional[int] = None,
) -> List[Any]:
    """Call an LLM endpoint for each prompt concurrently and return all results.

    - Keeps running on individual failures and returns exceptions in the results list.
    - Caps concurrency with a `Semaphore`.
    - Applies a per-task timeout with `asyncio.wait_for`.
    - Optionally runs a CPU-bound postprocessing function in a ProcessPoolExecutor.
    """

    prompts = list(prompts)
    sem = asyncio.Semaphore(concurrency)

    executor: Optional[ProcessPoolExecutor]
    if cpu_bound_fn:
        executor = ProcessPoolExecutor(max_workers=cpu_workers)
    else:
        executor = None

    async with aiohttp.ClientSession() as session:
        loop = asyncio.get_running_loop()

        async def worker(prompt: str) -> Any:
            async with sem:
                try:
                    coro = _fetch(session, url, prompt, headers)
                    result = await asyncio.wait_for(coro, timeout=per_task_timeout)

                    if cpu_bound_fn:
                        # run CPU-bound processing in process pool
                        processed = await loop.run_in_executor(executor, cpu_bound_fn, result)
                        return processed

                    return result
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    return exc

        tasks = [asyncio.create_task(worker(p)) for p in prompts]
        results = await asyncio.gather(*tasks, return_exceptions=True)

    if executor:
        executor.shutdown(wait=True)

    return results


if __name__ == "__main__":
    import json

    async def main():
        # Example: echo endpoint that returns what we send
        url = "https://httpbin.org/post"
        prompts = [f"Prompt {i}" for i in range(1, 101)]

        results = await batch_llm_calls(prompts, url, concurrency=5, per_task_timeout=10)
        print(json.dumps([r if not isinstance(r, Exception) else {"error": str(r)} for r in results], indent=2))

    asyncio.run(main())

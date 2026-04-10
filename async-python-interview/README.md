# Async LLM batch caller

Example usage of the async batcher:

Run the example (requires `aiohttp`):

```bash
python async_batch.py
```

Key function: `batch_llm_calls(prompts, url, headers=None, concurrency=5, per_task_timeout=30)`

Returns a list of results in the same order as `prompts`. Exceptions are returned in-place for failed tasks.

# async-jobq

A small, dependency-free **asyncio job queue** with a bounded worker pool,
priorities, and retries with exponential backoff. A focused demonstration of
async control flow, backpressure and error handling.

## Features

- **Bounded concurrency** — at most `concurrency` jobs run at once.
- **Priorities** — lower numbers run first; ties break FIFO, so ordering is
  deterministic.
- **Retries + backoff** — `base_delay * 2**(attempt-1)` between attempts.
- **No lost work** — every job yields a `JobResult` (success or captured error).

## Example

```python
import asyncio
from async_jobq import Job, run_jobs

async def fetch(url):
    ...  # do async work
    return len(url)

jobs = [
    Job(id="a", func=fetch, args=("https://example.com",), priority=1, max_retries=3),
    Job(id="b", func=fetch, args=("https://anthropic.com",), priority=5),
]

results = asyncio.run(run_jobs(jobs, concurrency=4))
for job_id, r in results.items():
    print(job_id, "ok" if r.ok else r.error, "after", r.attempts, "attempt(s)")
```

## Why retries are first-class

Real workloads (HTTP calls, model APIs, DB writes) fail transiently. A job
declares its own `max_retries`; the queue retries with exponential backoff and
only records a failure once retries are exhausted — so a flaky dependency
degrades gracefully instead of dropping work.

## Tests

```bash
python -m unittest discover -s tests -v
```

The tests assert priority ordering, retry counts, and that concurrency never
exceeds the configured bound.

## License

MIT — see [LICENSE](LICENSE).

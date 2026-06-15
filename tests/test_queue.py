import asyncio
import unittest

from async_jobq import AsyncJobQueue, Job, run_jobs


class TestQueue(unittest.IsolatedAsyncioTestCase):
    async def test_all_jobs_produce_results(self):
        async def double(x):
            return x * 2

        jobs = [Job(id=str(i), func=double, args=(i,)) for i in range(5)]
        results = await run_jobs(jobs, concurrency=3)
        self.assertEqual(len(results), 5)
        self.assertTrue(all(r.ok for r in results.values()))
        self.assertEqual(results["4"].value, 8)

    async def test_retries_until_success(self):
        attempts = {"n": 0}

        async def flaky():
            attempts["n"] += 1
            if attempts["n"] < 3:
                raise RuntimeError("transient")
            return "ok"

        results = await run_jobs(
            [Job(id="f", func=flaky, max_retries=5)], base_delay=0.0
        )
        self.assertTrue(results["f"].ok)
        self.assertEqual(results["f"].value, "ok")
        self.assertEqual(results["f"].attempts, 3)

    async def test_failure_recorded_after_exhausting_retries(self):
        async def always_fail():
            raise ValueError("nope")

        results = await run_jobs(
            [Job(id="x", func=always_fail, max_retries=2)], base_delay=0.0
        )
        self.assertFalse(results["x"].ok)
        self.assertIsInstance(results["x"].error, ValueError)
        self.assertEqual(results["x"].attempts, 3)  # 1 initial + 2 retries

    async def test_priority_ordering_with_single_worker(self):
        order: list[str] = []

        def make(name):
            async def job():
                order.append(name)
            return job

        q = AsyncJobQueue(concurrency=1, base_delay=0.0)
        q.add(Job(id="low", func=make("low"), priority=10))
        q.add(Job(id="high", func=make("high"), priority=1))
        q.add(Job(id="mid", func=make("mid"), priority=5))
        await q.run()
        self.assertEqual(order, ["high", "mid", "low"])

    async def test_concurrency_is_bounded(self):
        active = 0
        peak = 0
        lock = asyncio.Lock()

        async def tracked():
            nonlocal active, peak
            async with lock:
                active += 1
                peak = max(peak, active)
            await asyncio.sleep(0.01)
            async with lock:
                active -= 1

        jobs = [Job(id=str(i), func=tracked) for i in range(10)]
        await run_jobs(jobs, concurrency=3)
        self.assertLessEqual(peak, 3)


if __name__ == "__main__":
    unittest.main()

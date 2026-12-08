import asyncio
import time
from collections import Counter
import httpx
import pytest

BASE_URL = "http://localhost:8080"


@pytest.mark.asyncio
async def test_flash_sale_concurrency_and_load_balancing():
    item_id = "flash-item-2027"
    initial_stock = 50
    concurrent_buyers = 500

    async with httpx.AsyncClient(base_url=BASE_URL, timeout=15.0) as client:
        seed_res = await client.post("/seed", json={"item_id": item_id, "quantity": initial_stock})
        assert seed_res.status_code == 200

        start_time = time.perf_counter()

        async def attempt_buy(user_idx: int):
            req_start = time.perf_counter()
            res = await client.post("/checkout", json={"item_id": item_id, "user_id": f"buyer-{user_idx}"})
            latency_ms = (time.perf_counter() - req_start) * 1000
            return res.status_code, res.json(), latency_ms

        results = await asyncio.gather(*(attempt_buy(i) for i in range(concurrent_buyers)))
        total_duration = time.perf_counter() - start_time

        successes = [body for status, body, _ in results if status == 201]
        out_of_stock = [status for status, _, _ in results if status == 409]
        latencies = sorted(lat for _, _, lat in results)

        assert len(successes) == initial_stock, f"Expected {initial_stock} orders, got {len(successes)}"
        assert len(out_of_stock) == concurrent_buyers - initial_stock

        stock_res = await client.get(f"/stock/{item_id}")
        assert stock_res.json()["remaining_stock"] == 0

        node_distribution = Counter(order["served_by"] for order in successes)
        p95_ms = latencies[int(0.95 * len(latencies))]
        rps = concurrent_buyers / total_duration

        print("\n--- CloudScale Cart Concurrency Benchmark ---")
        print(f"Total Requests: {concurrent_buyers} | Confirmed Orders: {len(successes)} | Rejected (409): {len(out_of_stock)}")
        print(f"Throughput: {rps:.1f} req/s | p95 Latency: {p95_ms:.2f} ms")
        print(f"Load Distribution Across Replicas: {dict(node_distribution)}")

import asyncio
import json
import os
import asyncpg
import redis.asyncio as redis

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://admin:secret@localhost:5432/cloudscale")
STREAM_NAME = "orders_stream"
GROUP_NAME = "fulfillment_workers"
CONSUMER_NAME = os.getenv("HOSTNAME", "worker-1")


async def ensure_consumer_group(r: redis.Redis) -> None:
    try:
        await r.xgroup_create(name=STREAM_NAME, groupname=GROUP_NAME, id="0", mkstream=True)
    except redis.ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise


async def run_worker() -> None:
    r = redis.from_url(REDIS_URL, decode_responses=True)
    pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=5)

    async with pool.acquire() as conn:
        await conn.execute(
            "CREATE TABLE IF NOT EXISTS order_audit_logs ("
            "audit_id SERIAL PRIMARY KEY, "
            "order_id UUID UNIQUE NOT NULL, "
            "item_id TEXT NOT NULL, "
            "user_id TEXT NOT NULL, "
            "served_by TEXT NOT NULL, "
            "processed_by TEXT NOT NULL, "
            "processed_at TIMESTAMPTZ DEFAULT NOW());"
        )

    await ensure_consumer_group(r)
    print(f"[{CONSUMER_NAME}] Listening on stream '{STREAM_NAME}'...")

    try:
        while True:
            entries = await r.xreadgroup(
                groupname=GROUP_NAME,
                consumername=CONSUMER_NAME,
                streams={STREAM_NAME: ">"},
                count=10,
                block=2000,
            )

            for _, messages in entries:
                for msg_id, fields in messages:
                    payload = json.loads(fields["payload"])
                    async with pool.acquire() as conn:
                        await conn.execute(
                            "INSERT INTO order_audit_logs (order_id, item_id, user_id, served_by, processed_by) "
                            "VALUES ($1, $2, $3, $4, $5) ON CONFLICT (order_id) DO NOTHING",
                            payload["order_id"],
                            payload["item_id"],
                            payload["user_id"],
                            payload["served_by"],
                            CONSUMER_NAME,
                        )
                    await r.xack(STREAM_NAME, GROUP_NAME, msg_id)
                    print(f"[{CONSUMER_NAME}] Confirmed & audited order {payload['order_id']}")
    finally:
        await pool.close()
        await r.aclose()


if __name__ == "__main__":
    asyncio.run(run_worker())

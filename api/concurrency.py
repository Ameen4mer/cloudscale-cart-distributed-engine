import json
import uuid
import redis.asyncio as redis

ATOMIC_CHECKOUT_LUA = """
local stock = tonumber(redis.call('GET', KEYS[1]))
if not stock or stock <= 0 then
    return -1
end
redis.call('DECR', KEYS[1])
redis.call('XADD', KEYS[2], '*', 'payload', ARGV[1])
return stock - 1
"""


class InventoryManager:
    def __init__(self, redis_client: redis.Redis):
        self.redis = redis_client
        self._checkout_script = self.redis.register_script(ATOMIC_CHECKOUT_LUA)

    async def seed_stock(self, item_id: str, quantity: int) -> None:
        await self.redis.set(f"stock:{item_id}", quantity)

    async def get_stock(self, item_id: str) -> int:
        val = await self.redis.get(f"stock:{item_id}")
        return int(val) if val is not None else 0

    async def reserve_item(self, item_id: str, user_id: str, node_id: str) -> dict | None:
        order_id = str(uuid.uuid4())
        event_payload = json.dumps({
            "order_id": order_id,
            "item_id": item_id,
            "user_id": user_id,
            "served_by": node_id,
        })

        remaining = await self._checkout_script(
            keys=[f"stock:{item_id}", "orders_stream"],
            args=[event_payload],
        )

        if int(remaining) < 0:
            return None

        return {
            "order_id": order_id,
            "item_id": item_id,
            "user_id": user_id,
            "remaining_stock": int(remaining),
            "served_by": node_id,
        }

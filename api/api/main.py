import os
from contextlib import asynccontextmanager
import asyncpg
import redis.asyncio as redis
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field
from concurrency import InventoryManager

NODE_ID = os.getenv("NODE_ID", "api-local")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://admin:secret@localhost:5432/cloudscale")


class SeedRequest(BaseModel):
    item_id: str = Field(..., examples=["drop-001"])
    quantity: int = Field(..., gt=0, examples=[50])


class CheckoutRequest(BaseModel):
    item_id: str = Field(..., examples=["drop-001"])
    user_id: str = Field(..., examples=["user-101"])


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.redis = redis.from_url(REDIS_URL, decode_responses=True)
    app.state.inventory = InventoryManager(app.state.redis)
    app.state.db_pool = await asyncpg.create_pool(DATABASE_URL, min_size=2, max_size=10)

    async with app.state.db_pool.acquire() as conn:
        await conn.execute(
            "CREATE TABLE IF NOT EXISTS orders ("
            "order_id UUID PRIMARY KEY, "
            "item_id TEXT NOT NULL, "
            "user_id TEXT NOT NULL, "
            "served_by TEXT NOT NULL, "
            "created_at TIMESTAMPTZ DEFAULT NOW());"
        )
    yield
    await app.state.db_pool.close()
    await app.state.redis.aclose()


app = FastAPI(title="CloudScale Cart API", lifespan=lifespan)


@app.get("/health")
async def health_check():
    await app.state.redis.ping()
    return {"status": "healthy", "node": NODE_ID}


@app.post("/seed")
async def seed_inventory(req: SeedRequest):
    await app.state.inventory.seed_stock(req.item_id, req.quantity)
    return {"item_id": req.item_id, "seeded_quantity": req.quantity, "node": NODE_ID}


@app.get("/stock/{item_id}")
async def check_stock(item_id: str):
    remaining = await app.state.inventory.get_stock(item_id)
    return {"item_id": item_id, "remaining_stock": remaining, "node": NODE_ID}


@app.post("/checkout", status_code=201)
async def checkout(req: CheckoutRequest):
    reservation = await app.state.inventory.reserve_item(req.item_id, req.user_id, NODE_ID)
    if reservation is None:
        raise HTTPException(status_code=409, detail="Out of stock")

    async with app.state.db_pool.acquire() as conn:
        await conn.execute(
            "INSERT INTO orders (order_id, item_id, user_id, served_by) VALUES ($1, $2, $3, $4)",
            reservation["order_id"],
            reservation["item_id"],
            reservation["user_id"],
            NODE_ID,
        )

    return reservation

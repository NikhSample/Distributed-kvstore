from fastapi import FastAPI
from contextlib import asynccontextmanager
from kvstore.src.router import ShardRouter
from kvstore.api import routes as api_routes

@asynccontextmanager
async def lifespan(app: FastAPI):
    print("--- Starting up application and initializing ShardRouter... ---")
    shard_router = ShardRouter()
    app.state.shard_router = shard_router
    yield
    print("--- Shutting down... ---")
    app.state.shard_router.close_all()

app = FastAPI(
    title="Distributed Key-Value Store",
    description="A resilient, sharded key-value store with automated failover recovery.",
    version="1.0.0",
    lifespan=lifespan
)

app.include_router(api_routes.router, prefix="/api/v1", tags=["Key-Value Operations"])

@app.get("/", tags=["Health Check"])
def read_root():
    return {"status": "ok", "message": "Distributed KV Store is running."}

# To run the app: uvicorn main:app --reload
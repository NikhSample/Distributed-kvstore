from fastapi import APIRouter, Depends, HTTPException, Request, status
from kvstore.src.router import ShardRouter
from .schemas import (
    KeyValuePutRequest, KeyValueGetResponse, SuccessResponse,
    KeyValueBatchRequest, ShardInspectionResponse
)

router = APIRouter()

def get_shard_router(request: Request) -> ShardRouter:
    return request.app.state.shard_router

# batch insert
@router.post("/kv/batch", response_model=SuccessResponse, status_code=status.HTTP_201_CREATED)
def create_key_value_batch(
    batch: KeyValueBatchRequest, 
    shard_router: ShardRouter = Depends(get_shard_router)
):
    items = [(item.key, item.value) for item in batch.items]
    success = shard_router.put_batch(items)
    if not success:
        raise HTTPException(status_code=500, detail="Batch write operation failed for one or more shards.")
    return SuccessResponse(message=f"Successfully stored batch of {len(items_to_insert)} items.")

# shows all shards data
@router.get("/inspect", response_model=ShardInspectionResponse)
def inspect_all_shards(shard_router: ShardRouter = Depends(get_shard_router)):
    return shard_router.inspect_shards()


# create api point
@router.post("/kv", response_model=SuccessResponse, status_code=status.HTTP_201_CREATED)
def create_key_value(item: KeyValuePutRequest, shard_router: ShardRouter = Depends(get_shard_router)):
    success = shard_router.put(item.key, item.value)
    if not success:
        raise HTTPException(status_code=500, detail="Failed to write data")
    return SuccessResponse(message=f"Successfully stored key '{item.key}'.")

# read api point
@router.get("/kv/{key}", response_model=KeyValueGetResponse)
def read_key_value(key: str, shard_router: ShardRouter = Depends(get_shard_router)):
    value = shard_router.get(key)
    if value is None:
        raise HTTPException(status_code=404, detail=f"Key '{key}' not found")
    return KeyValueGetResponse(key=key, value=value)

# delete api point
@router.delete("/kv/{key}", response_model=SuccessResponse)
def delete_key_value(key: str, shard_router: ShardRouter = Depends(get_shard_router)):
    success = shard_router.delete(key)
    if not success:
        raise HTTPException(status_code=500, detail="Failed to delete data")
    return SuccessResponse(message=f"Successfully deleted key '{key}'.")
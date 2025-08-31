from pydantic import BaseModel, Field
from typing import List, Dict, Any

class KeyValueItem(BaseModel):
    key: str
    value: str

class KeyValueBatchRequest(BaseModel):
    items: List[KeyValueItem] = Field(..., min_items=1)

class ShardInspectionResponse(BaseModel):
    primaries: Dict[str, Any]
    replicas: Dict[str, Any]

class KeyValuePutRequest(BaseModel):
    key: str = Field(..., description="The key for the data entry.", min_length=1)
    value: str = Field(..., description="The value to be stored.")

class KeyValueGetResponse(BaseModel):
    key: str
    value: str

class SuccessResponse(BaseModel):
    status: str = "success"
    message: str
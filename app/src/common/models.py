from datetime import datetime
from pydantic import BaseModel, Field
from typing import Literal
import uuid

class TransactionEvent(BaseModel):
    event_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    user_id: str
    amount: float
    currency: str = "USD"
    status: Literal["APPROVED", "DECLINED", "PENDING"]
    merchant: str
    event_time: datetime

class AppEvent(BaseModel):
    event_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    user_id: str
    event_type: Literal["LOGIN", "LOGOUT", "VIEW_ITEM", "ADD_TO_CART", "CHECKOUT"]
    device: Literal["ios", "android", "web"]
    ip: str
    event_time: datetime

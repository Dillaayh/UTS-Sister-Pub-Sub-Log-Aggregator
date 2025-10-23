from pydantic import BaseModel, Field, validator
from typing import Dict, Any, Optional
from datetime import datetime
import uuid

class Event(BaseModel):
    """Model untuk event yang dikirim ke sistem"""
    topic: str = Field(..., description="Topic/kategori event")
    event_id: str = Field(default_factory=lambda: str(uuid.uuid4()), description="Unique identifier untuk event")
    timestamp: str = Field(default_factory=lambda: datetime.utcnow().isoformat(), description="Timestamp dalam ISO8601")
    source: str = Field(..., description="Sumber yang mengirim event")
    payload: Dict[str, Any] = Field(..., description="Data payload event")
    
    @validator('timestamp')
    def validate_timestamp(cls, v):
        """Validasi format timestamp ISO8601"""
        try:
            datetime.fromisoformat(v.replace('Z', '+00:00'))
            return v
        except ValueError:
            raise ValueError("Timestamp harus dalam format ISO8601")
    
    class Config:
        json_schema_extra = {
            "example": {
                "topic": "user.login",
                "event_id": "550e8400-e29b-41d4-a716-446655440000",
                "timestamp": "2025-10-19T12:00:00.000Z",
                "source": "auth-service",
                "payload": {
                    "user_id": "12345",
                    "ip_address": "192.168.1.1"
                }
            }
        }

class EventBatch(BaseModel):
    """Model untuk batch events"""
    events: list[Event]

class StatsResponse(BaseModel):
    """Response model untuk endpoint /stats"""
    received: int
    unique_processed: int
    duplicate_dropped: int
    topics: list[str]
    uptime_seconds: float
    
class EventsResponse(BaseModel):
    """Response model untuk endpoint /events"""
    topic: Optional[str]
    total: int
    events: list[Event]

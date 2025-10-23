import pytest
from httpx import AsyncClient
from src.main import app
import asyncio

@pytest.mark.asyncio
async def test_health_check():
    """Test health check endpoint"""
    async with AsyncClient(app=app, base_url="http://test") as client:
        async with app.router.lifespan_context(app):
            response = await client.get("/")
            assert response.status_code == 200
            data = response.json()
            assert data["status"] == "running"

@pytest.mark.asyncio
async def test_publish_single_event():
    """Test publish single event"""
    async with AsyncClient(app=app, base_url="http://test") as client:
        async with app.router.lifespan_context(app):
            event_data = {
                "topic": "test.event",
                "event_id": "test-event-123",
                "timestamp": "2025-10-21T21:42:00.000Z",
                "source": "test-source",
                "payload": {"key": "value"}
            }
            
            response = await client.post("/publish", json=event_data)
            assert response.status_code == 200
            data = response.json()
            assert data["status"] == "accepted"
            assert data["event_id"] == "test-event-123"
            
            # Wait for async processing
            await asyncio.sleep(0.5)

@pytest.mark.asyncio
async def test_get_stats():
    """Test get stats endpoint"""
    async with AsyncClient(app=app, base_url="http://test") as client:
        async with app.router.lifespan_context(app):
            response = await client.get("/stats")
            assert response.status_code == 200
            data = response.json()
            assert "received" in data
            assert "unique_processed" in data
            assert "duplicate_dropped" in data
            assert "topics" in data
            assert "uptime_seconds" in data

@pytest.mark.asyncio
async def test_duplicate_event_handling():
    """Test sistem menolak event duplikat"""
    async with AsyncClient(app=app, base_url="http://test") as client:
        async with app.router.lifespan_context(app):
            event_data = {
                "topic": "test.duplicate",
                "event_id": "duplicate-event-999",
                "timestamp": "2025-10-21T21:42:00.000Z",
                "source": "test-source",
                "payload": {"test": "data"}
            }
            
            # Send pertama
            await client.post("/publish", json=event_data)
            await asyncio.sleep(0.5)
            
            # Get stats before duplicate
            stats1 = await client.get("/stats")
            unique1 = stats1.json()["unique_processed"]
            
            # Send duplikat
            await client.post("/publish", json=event_data)
            await asyncio.sleep(0.5)
            
            # Get stats after duplicate
            stats2 = await client.get("/stats")
            data2 = stats2.json()
            
            # unique_processed tidak bertambah
            assert data2["unique_processed"] == unique1
            # duplicate_dropped bertambah
            assert data2["duplicate_dropped"] >= 1

@pytest.mark.asyncio
async def test_get_events_by_topic():
    """Test get events dengan filter topic"""
    async with AsyncClient(app=app, base_url="http://test") as client:
        async with app.router.lifespan_context(app):
            event_data = {
                "topic": "test.filter",
                "event_id": "filter-event-123",
                "timestamp": "2025-10-21T21:42:00.000Z",
                "source": "test-source",
                "payload": {"test": "filter"}
            }
            
            await client.post("/publish", json=event_data)
            await asyncio.sleep(0.5)
            
            # Get events dengan filter topic
            response = await client.get("/events?topic=test.filter")
            assert response.status_code == 200
            data = response.json()
            assert data["topic"] == "test.filter"
            assert data["total"] >= 0

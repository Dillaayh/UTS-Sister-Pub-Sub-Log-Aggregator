import pytest
import asyncio
from httpx import AsyncClient
from src.dedup_store import DedupStore
import os
import tempfile

@pytest.fixture
def temp_db():
    """Temporary database untuk testing"""
    fd, path = tempfile.mkstemp(suffix=".db")
    yield path
    os.close(fd)
    os.unlink(path)

@pytest.fixture
async def dedup_store(temp_db):
    """Dedup store untuk testing"""
    store = DedupStore(temp_db)
    await store.initialize()
    yield store
    await store.clear()

@pytest.fixture
async def test_client():
    """
    HTTP client untuk testing FastAPI dengan lifecycle support.
    Ini akan trigger lifespan event agar global variables terinisialisasi.
    """
    from src.main import app
    
    async with AsyncClient(app=app, base_url="http://test") as client:
        # Trigger lifespan startup
        async with app.router.lifespan_context(app):
            yield client

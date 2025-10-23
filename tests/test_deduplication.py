import pytest
from src.models import Event

@pytest.mark.asyncio
async def test_dedup_store_initialization(dedup_store):
    """Test 1: Dedup store dapat diinisialisasi dengan benar"""
    count = await dedup_store.get_processed_count()
    assert count == 0

@pytest.mark.asyncio
async def test_duplicate_detection(dedup_store):
    """Test 2: Sistem dapat mendeteksi event duplikat"""
    # Event pertama
    is_dup = await dedup_store.is_duplicate("test.topic", "event-123")
    assert is_dup is False
    
    # Mark sebagai processed
    success = await dedup_store.mark_processed("test.topic", "event-123", "test-source")
    assert success is True
    
    # Event kedua dengan ID sama (duplikat)
    is_dup = await dedup_store.is_duplicate("test.topic", "event-123")
    assert is_dup is True
    
    # Coba mark lagi (harus gagal)
    success = await dedup_store.mark_processed("test.topic", "event-123", "test-source")
    assert success is False

@pytest.mark.asyncio
async def test_different_topics_same_event_id(dedup_store):
    """Test 3: Event dengan ID sama tapi topic berbeda tidak dianggap duplikat"""
    # Event di topic1
    await dedup_store.mark_processed("topic1", "event-123", "source1")
    
    # Event dengan ID sama di topic2
    is_dup = await dedup_store.is_duplicate("topic2", "event-123")
    assert is_dup is False
    
    success = await dedup_store.mark_processed("topic2", "event-123", "source2")
    assert success is True

@pytest.mark.asyncio
async def test_get_topics(dedup_store):
    """Test 4: Dapat mengambil daftar topics yang sudah diproses"""
    await dedup_store.mark_processed("topic.a", "event-1", "source1")
    await dedup_store.mark_processed("topic.b", "event-2", "source1")
    await dedup_store.mark_processed("topic.a", "event-3", "source1")
    
    topics = await dedup_store.get_topics()
    assert len(topics) == 2
    assert "topic.a" in topics
    assert "topic.b" in topics

@pytest.mark.asyncio
async def test_processed_count(dedup_store):
    """Test 5: Dapat menghitung jumlah event yang diproses"""
    initial_count = await dedup_store.get_processed_count()
    
    await dedup_store.mark_processed("topic1", "event-1", "source1")
    await dedup_store.mark_processed("topic1", "event-2", "source1")
    await dedup_store.mark_processed("topic2", "event-3", "source1")
    
    final_count = await dedup_store.get_processed_count()
    assert final_count == initial_count + 3

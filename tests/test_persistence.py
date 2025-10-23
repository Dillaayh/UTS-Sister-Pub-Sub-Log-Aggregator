import pytest
import asyncio
from src.dedup_store import DedupStore

@pytest.mark.asyncio
async def test_persistence_after_restart(temp_db):
    """Test persistensi dedup store setelah restart"""
    # Inisialisasi pertama
    store1 = DedupStore(temp_db)
    await store1.initialize()
    
    # Tambah data
    await store1.mark_processed("persistent.topic", "event-persist-1", "source1")
    await store1.mark_processed("persistent.topic", "event-persist-2", "source1")
    
    count1 = await store1.get_processed_count()
    assert count1 == 2
    
    # Simulasi restart: buat instance baru dengan db yang sama
    store2 = DedupStore(temp_db)
    await store2.initialize()
    
    # Data harus masih ada
    count2 = await store2.get_processed_count()
    assert count2 == 2
    
    # Check duplikasi masih terdeteksi
    is_dup = await store2.is_duplicate("persistent.topic", "event-persist-1")
    assert is_dup is True

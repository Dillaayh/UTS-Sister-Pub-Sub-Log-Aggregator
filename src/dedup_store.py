import aiosqlite
import logging
from datetime import datetime
from pathlib import Path
from typing import Optional, List, Tuple

logger = logging.getLogger(__name__)

class DedupStore:
    """
    Persistent deduplication store menggunakan SQLite.
    Menyimpan (topic, event_id) untuk mencegah reprocessing.
    """
    
    def __init__(self, db_path: str):
        self.db_path = db_path
        self._ensure_db_directory()
    
    def _ensure_db_directory(self):
        """Pastikan direktori database ada"""
        Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
    
    async def initialize(self):
        """Inisialisasi database dan buat tabel jika belum ada"""
        async with aiosqlite.connect(self.db_path) as db:
            await db.execute("""
                CREATE TABLE IF NOT EXISTS processed_events (
                    topic TEXT NOT NULL,
                    event_id TEXT NOT NULL,
                    processed_at TEXT NOT NULL,
                    source TEXT,
                    PRIMARY KEY (topic, event_id)
                )
            """)
            
            # Index untuk query berdasarkan topic
            await db.execute("""
                CREATE INDEX IF NOT EXISTS idx_topic 
                ON processed_events(topic)
            """)
            
            # Index untuk query berdasarkan timestamp
            await db.execute("""
                CREATE INDEX IF NOT EXISTS idx_processed_at 
                ON processed_events(processed_at)
            """)
            
            await db.commit()
            logger.info(f"Database initialized at {self.db_path}")
    
    async def is_duplicate(self, topic: str, event_id: str) -> bool:
        """
        Check apakah event sudah pernah diproses.
        Returns True jika duplicate, False jika belum pernah diproses.
        """
        async with aiosqlite.connect(self.db_path) as db:
            cursor = await db.execute(
                "SELECT 1 FROM processed_events WHERE topic = ? AND event_id = ? LIMIT 1",
                (topic, event_id)
            )
            result = await cursor.fetchone()
            return result is not None
    
    async def mark_processed(self, topic: str, event_id: str, source: str) -> bool:
        """
        Tandai event sebagai sudah diproses.
        Returns True jika berhasil disimpan, False jika sudah ada (race condition).
        """
        try:
            async with aiosqlite.connect(self.db_path) as db:
                await db.execute(
                    """INSERT INTO processed_events (topic, event_id, processed_at, source) 
                       VALUES (?, ?, ?, ?)""",
                    (topic, event_id, datetime.utcnow().isoformat(), source)
                )
                await db.commit()
                return True
        except aiosqlite.IntegrityError:
            # Duplicate key - event sudah ada
            logger.warning(f"Duplicate event detected: topic={topic}, event_id={event_id}")
            return False
    
    async def get_processed_count(self) -> int:
        """Hitung total event yang sudah diproses"""
        async with aiosqlite.connect(self.db_path) as db:
            cursor = await db.execute("SELECT COUNT(*) FROM processed_events")
            result = await cursor.fetchone()
            return result[0] if result else 0
    
    async def get_topics(self) -> List[str]:
        """Ambil daftar semua topic yang pernah diproses"""
        async with aiosqlite.connect(self.db_path) as db:
            cursor = await db.execute("SELECT DISTINCT topic FROM processed_events")
            results = await cursor.fetchall()
            return [row[0] for row in results]
    
    async def get_events_by_topic(self, topic: Optional[str] = None) -> List[Tuple[str, str, str]]:
        """
        Ambil event yang sudah diproses, opsional filter by topic.
        Returns list of (topic, event_id, processed_at)
        """
        async with aiosqlite.connect(self.db_path) as db:
            if topic:
                cursor = await db.execute(
                    "SELECT topic, event_id, processed_at FROM processed_events WHERE topic = ? ORDER BY processed_at DESC",
                    (topic,)
                )
            else:
                cursor = await db.execute(
                    "SELECT topic, event_id, processed_at FROM processed_events ORDER BY processed_at DESC"
                )
            return await cursor.fetchall()
    
    async def clear(self):
        """Hapus semua data (untuk testing)"""
        async with aiosqlite.connect(self.db_path) as db:
            await db.execute("DELETE FROM processed_events")
            await db.commit()
            logger.info("Dedup store cleared")

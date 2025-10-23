import asyncio
import logging
from typing import Dict, Any
from datetime import datetime
from src.models import Event
from src.dedup_store import DedupStore


logger = logging.getLogger(__name__)


class IdempotentConsumer:
    """
    Consumer yang memproses event dari queue dengan idempotency guarantee.
    Event dengan (topic, event_id) yang sama hanya diproses sekali.
    """
    
    def __init__(self, queue: asyncio.Queue, dedup_store: DedupStore):
        self.queue = queue
        self.dedup_store = dedup_store
        self.stats = {
            "received": 0,
            "unique_processed": 0,
            "duplicate_dropped": 0
        }
        self.processed_events: Dict[str, Event] = {}
        self.running = False
        self.start_time = datetime.utcnow()
    
    async def start(self):
        """Mulai consumer loop"""
        self.running = True
        self.start_time = datetime.utcnow()
        logger.info("Consumer started")
        
        while self.running:
            try:
                # OPTIMIZED: Kurangi timeout untuk lebih responsif
                event = await asyncio.wait_for(self.queue.get(), timeout=0.01)
                await self._process_event(event)
                self.queue.task_done()
            except asyncio.TimeoutError:
                # Tidak ada event, lanjutkan loop
                # OPTIMIZED: Tidak sleep, langsung lanjut untuk cek queue lagi
                continue
            except Exception as e:
                logger.error(f"Error in consumer loop: {e}", exc_info=True)
                # OPTIMIZED: Kurangi sleep interval untuk error recovery
                await asyncio.sleep(0.01)
    
    async def _process_event(self, event: Event):
        """
        Proses single event dengan idempotency check.
        OPTIMIZED: Mengurangi overhead logging untuk performance.
        """
        self.stats["received"] += 1
        
        # Check deduplication
        is_dup = await self.dedup_store.is_duplicate(event.topic, event.event_id)
        
        if is_dup:
            # Event sudah pernah diproses
            self.stats["duplicate_dropped"] += 1
            # ✅ CHANGED: logger.debug → logger.info untuk muncul di logs
            logger.info(
                f"🔄 DUPLICATE DETECTED - Dropped: topic={event.topic}, "
                f"event_id={event.event_id}, source={event.source}"
            )
            return
        
        # Mark sebagai processed
        success = await self.dedup_store.mark_processed(
            event.topic, 
            event.event_id, 
            event.source
        )
        
        if success:
            # Event berhasil diproses
            self.stats["unique_processed"] += 1
            
            # Simpan ke in-memory cache (untuk GET /events)
            cache_key = f"{event.topic}:{event.event_id}"
            self.processed_events[cache_key] = event
            
            # ✅ CHANGED: logger.debug → logger.info untuk muncul di logs
            logger.info(
                f"✅ PROCESSED - topic={event.topic}, event_id={event.event_id}, "
                f"source={event.source}"
            )
        else:
            # Race condition: event sudah diproses oleh thread lain
            self.stats["duplicate_dropped"] += 1
            logger.info(f"⚠️ Race condition duplicate: topic={event.topic}, event_id={event.event_id}")
    
    async def stop(self):
        """Stop consumer loop"""
        self.running = False
        logger.info("Consumer stopped")
    
    def get_stats(self) -> Dict[str, Any]:
        """Ambil statistik consumer"""
        uptime = (datetime.utcnow() - self.start_time).total_seconds()
        return {
            **self.stats,
            "uptime_seconds": uptime,
            "queue_size": self.queue.qsize()
        }
    
    def get_processed_events(self, topic: str = None) -> list[Event]:
        """Ambil daftar event yang sudah diproses, opsional filter by topic"""
        if topic:
            return [
                event for key, event in self.processed_events.items()
                if event.topic == topic
            ]
        return list(self.processed_events.values())

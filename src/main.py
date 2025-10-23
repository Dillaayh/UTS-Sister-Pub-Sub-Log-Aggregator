from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse
import asyncio
import logging
from contextlib import asynccontextmanager
from typing import Optional, List
import uvicorn

from src.models import Event, EventBatch, StatsResponse, EventsResponse
from src.dedup_store import DedupStore
from src.consumer import IdempotentConsumer
from src.config import config

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Global variables
event_queue: asyncio.Queue = None
dedup_store: DedupStore = None
consumer: IdempotentConsumer = None
consumer_task: asyncio.Task = None

@asynccontextmanager
async def lifespan(app: FastAPI):
    """Lifecycle manager untuk startup dan shutdown"""
    global event_queue, dedup_store, consumer, consumer_task
    
    # Startup
    logger.info("Starting Pub-Sub Log Aggregator...")
    
    # Initialize components
    event_queue = asyncio.Queue(maxsize=config.QUEUE_MAX_SIZE)
    dedup_store = DedupStore(config.DB_PATH)
    await dedup_store.initialize()
    
    consumer = IdempotentConsumer(event_queue, dedup_store)
    consumer_task = asyncio.create_task(consumer.start())
    
    logger.info(f"Application started on {config.HOST}:{config.PORT}")
    
    yield
    
    # Shutdown
    logger.info("Shutting down...")
    await consumer.stop()
    if consumer_task:
        consumer_task.cancel()
        try:
            await consumer_task
        except asyncio.CancelledError:
            pass
    logger.info("Application stopped")

# Create FastAPI app
app = FastAPI(
    title=config.APP_NAME,
    version=config.APP_VERSION,
    lifespan=lifespan
)

@app.get("/")
async def root():
    """Health check endpoint"""
    return {
        "status": "running",
        "app": config.APP_NAME,
        "version": config.APP_VERSION
    }

@app.post("/publish")
async def publish_event(event: Event):
    """
    Publish single event ke queue.
    Event akan diproses secara asynchronous oleh consumer.
    """
    try:
        await event_queue.put(event)
        logger.info(f"Event published: topic={event.topic}, event_id={event.event_id}")
        return {
            "status": "accepted",
            "event_id": event.event_id,
            "topic": event.topic
        }
    except asyncio.QueueFull:
        raise HTTPException(status_code=503, detail="Queue is full, try again later")

@app.post("/publish/batch")
async def publish_batch(batch: EventBatch):
    """
    Publish batch of events ke queue.
    """
    accepted = []
    rejected = []
    
    for event in batch.events:
        try:
            await event_queue.put(event)
            accepted.append(event.event_id)
            logger.info(f"Batch event published: topic={event.topic}, event_id={event.event_id}")
        except asyncio.QueueFull:
            rejected.append(event.event_id)
    
    return {
        "status": "completed",
        "accepted_count": len(accepted),
        "rejected_count": len(rejected),
        "accepted": accepted,
        "rejected": rejected
    }

@app.get("/events", response_model=EventsResponse)
async def get_events(topic: Optional[str] = Query(None, description="Filter by topic")):
    """
    Retrieve daftar event yang sudah diproses.
    Opsional filter berdasarkan topic.
    """
    events = consumer.get_processed_events(topic)
    
    return EventsResponse(
        topic=topic,
        total=len(events),
        events=events
    )

@app.get("/stats", response_model=StatsResponse)
async def get_stats():
    """
    Retrieve statistik sistem:
    - received: total event yang diterima
    - unique_processed: event unik yang diproses
    - duplicate_dropped: event duplikat yang di-drop
    - topics: daftar topic yang ada
    - uptime_seconds: waktu uptime sistem
    """
    stats = consumer.get_stats()
    topics = await dedup_store.get_topics()
    
    return StatsResponse(
        received=stats["received"],
        unique_processed=stats["unique_processed"],
        duplicate_dropped=stats["duplicate_dropped"],
        topics=topics,
        uptime_seconds=stats["uptime_seconds"]
    )

if __name__ == "__main__":
    uvicorn.run(
        "src.main:app",
        host=config.HOST,
        port=config.PORT,
        reload=False
    )

import asyncio
import httpx
import random
import uuid
from datetime import datetime
import os

AGGREGATOR_URL = os.getenv("AGGREGATOR_URL", "http://localhost:8080")
TOTAL_EVENTS = 5000
DUPLICATE_RATE = 0.2  # 20% duplikasi

async def publish_events():
    """Publish events dengan simulasi duplikasi"""
    async with httpx.AsyncClient() as client:
        events = []
        event_ids = []
        
        # Generate unique event IDs
        unique_count = int(TOTAL_EVENTS * (1 - DUPLICATE_RATE))
        for i in range(unique_count):
            event_ids.append(str(uuid.uuid4()))
        
        # Generate events dengan duplikasi
        topics = ["user.login", "user.logout", "order.created", "payment.completed", "error.occurred"]
        
        for i in range(TOTAL_EVENTS):
            # 20% chance untuk duplicate
            if random.random() < DUPLICATE_RATE and len(event_ids) > 10:
                event_id = random.choice(event_ids[:len(event_ids)//2])
            else:
                event_id = event_ids[i % len(event_ids)]
            
            event = {
                "topic": random.choice(topics),
                "event_id": event_id,
                "timestamp": datetime.utcnow().isoformat() + "Z",
                "source": f"publisher-{random.randint(1, 5)}",
                "payload": {
                    "index": i,
                    "data": f"test-data-{i}"
                }
            }
            
            try:
                response = await client.post(f"{AGGREGATOR_URL}/publish", json=event)
                if response.status_code == 200:
                    if i % 100 == 0:
                        print(f"Published {i}/{TOTAL_EVENTS} events")
            except Exception as e:
                print(f"Error publishing event {i}: {e}")
        
        print(f"\n✅ Publishing completed: {TOTAL_EVENTS} events sent")
        
        # Get stats
        try:
            await asyncio.sleep(2)  # Wait for processing
            response = await client.get(f"{AGGREGATOR_URL}/stats")
            if response.status_code == 200:
                stats = response.json()
                print("\n📊 Final Statistics:")
                print(f"  Received: {stats['received']}")
                print(f"  Unique Processed: {stats['unique_processed']}")
                print(f"  Duplicates Dropped: {stats['duplicate_dropped']}")
                print(f"  Topics: {len(stats['topics'])}")
                print(f"  Duplicate Rate: {stats['duplicate_dropped'] / stats['received'] * 100:.1f}%")
        except Exception as e:
            print(f"Error getting stats: {e}")

if __name__ == "__main__":
    asyncio.run(publish_events())

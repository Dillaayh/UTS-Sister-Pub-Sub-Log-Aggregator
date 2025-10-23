import os

class Config:
    """Konfigurasi aplikasi"""
    
    # Server Configuration
    HOST = os.getenv("HOST", "0.0.0.0")
    PORT = int(os.getenv("PORT", "8080"))
    
    # Database Configuration
    DB_PATH = os.getenv("DB_PATH", "data/dedup_store.db")
    
    # Queue Configuration
    QUEUE_MAX_SIZE = int(os.getenv("QUEUE_MAX_SIZE", "10000"))
    
    # Consumer Configuration
    CONSUMER_BATCH_SIZE = int(os.getenv("CONSUMER_BATCH_SIZE", "100"))
    CONSUMER_SLEEP_INTERVAL = float(os.getenv("CONSUMER_SLEEP_INTERVAL", "0.1"))
    
    # Application Metadata
    APP_NAME = "Pub-Sub Log Aggregator"
    APP_VERSION = "1.0.0"
    
config = Config()

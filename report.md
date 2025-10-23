# LAPORAN IMPLEMENTASI UTS SISTEM TERDISTRIBUSI
## Pub-Sub Log Aggregator dengan Idempotent Consumer dan Deduplication

**Nama:** Dilla Ayu Puspitasari 
**NIM:** 11221031  
**Mata Kuliah:** Sistem Terdistribusi  


## 1. RINGKASAN SISTEM DAN ARSITEKTUR

### 1.1 Deskripsi Sistem

Sistem Pub-Sub Log Aggregator adalah aplikasi terdistribusi yang mengimplementasikan pola publish-subscribe dengan jaminan idempotency dan persistent deduplication. Sistem ini menerima event dari publisher melalui REST API, memproses event secara asynchronous, dan memastikan setiap event unik hanya diproses sekali meskipun dikirim berulang kali (at-least-once delivery semantics).

Sistem ini dibangun dengan:
- **Backend Framework:** FastAPI (Python)
- **Message Queue:** asyncio.Queue (in-memory buffer)
- **Persistent Storage:** SQLite (deduplication store)
- **Containerization:** Docker
- **Testing Framework:** Pytest

### 1.2 Diagram Arsitektur
╔═══════════════════════════════════════════════════════════════════════╗
║                         PRESENTATION LAYER                            ║
╠═══════════════════════════════════════════════════════════════════════╣
║                                                                       ║
║   ┌─────────────────────────────────────────────────────────────┐     ║
║   │              FastAPI REST API Endpoints                     │     ║
║   │                                                             │     ║
║   │  GET /         - Health check                               │     ║
║   │  POST /publish - Publish single event                       │     ║
║   │  POST /publish/batch - Publish multiple events              │     ║
║   │  GET /events   - Retrieve processed events                  │     ║
║   │  GET /stats    - System statistics & metrics                │     ║
║   │  GET /docs     - Swagger UI documentation                   │     ║
║   └─────────────────────────────────────────────────────────────┘     ║
║                                                                       ║
╚═══════════════════════════════════════════════════════════════════════╝
                                    │
                                    ▼
╔═══════════════════════════════════════════════════════════════════════╗
║                          PROCESSING LAYER                             ║
╠═══════════════════════════════════════════════════════════════════════╣
║                                                                       ║
║   ┌─────────────────────────────────────────────────────────────┐     ║
║   │              Message Queue (asyncio.Queue)                  │     ║
║   │  • Decouples producer and consumer                          │     ║
║   │  • Non-blocking async operations                            │     ║
║   │  • Max size: 10,000 events                                  │     ║
║   └─────────────────────────────────────────────────────────────┘     ║
║                                    │                                  ║
║                                    ▼                                  ║
║   ┌─────────────────────────────────────────────────────────────┐     ║
║   │           Idempotent Consumer (Background Task)             │     ║
║   │                                                             │     ║
║   │  PROCESSING LOGIC:                                          │     ║
║   │  1. Dequeue event from queue                                │     ║
║   │  2. Check deduplication: is_duplicate(topic, event_id)?     │     ║
║   │     - If YES: Drop event, increment duplicate_dropped       │     ║
║   │     - If NO:  Continue to step 3                            │     ║
║   │  3. Mark as processed in database                           │     ║
║   │  4. Update in-memory stats                                  │     ║
║   │  5. Cache event for retrieval                               │     ║
║   └─────────────────────────────────────────────────────────────┘     ║
║                                                                       ║
╚═══════════════════════════════════════════════════════════════════════╝
                                    │
                                    ▼
╔═══════════════════════════════════════════════════════════════════════╗
║                           DATA LAYER                                  ║
╠═══════════════════════════════════════════════════════════════════════╣
║                                                                       ║
║   ┌─────────────────────────────────────────────────────────────┐     ║
║   │         SQLite Deduplication Store (Persistent)             │     ║
║   │                                                             │     ║
║   │  Database: data/dedup_store.db                              │     ║
║   │  Table: processed_events                                    │     ║
║   │                                                             │     ║
║   │  Columns:                                                   │     ║
║   │  • topic (TEXT)        - Event category                     │     ║
║   │  • event_id (TEXT)     - Unique identifier                  │     ║
║   │  • processed_at (TEXT) - Processing timestamp               │     ║
║   │  • source (TEXT)       - Event origin                       │     ║
║   │                                                             │     ║
║   │  PRIMARY KEY: (topic, event_id)                             │     ║
║   │  → Ensures uniqueness at database level                     │     ║
║   │  → ACID guarantees (Atomicity, Consistency)                 │     ║
║   │                                                             │     ║
║   │  Persistence:                                               │     ║
║   │  • Docker volume mount: /app/data                           │     ║
║   │  • Survives container restart                               │     ║
║   │  • No data loss on crash/restart                            │     ║
║   └─────────────────────────────────────────────────────────────┘     ║
║                                                                       ║
╚═══════════════════════════════════════════════════════════════════════╝

**Alur Kerja:**
1. Publisher mengirim event ke endpoint `/publish`
2. Event masuk ke asyncio.Queue (non-blocking)
3. Consumer mengambil event dari queue
4. Consumer memeriksa apakah `(topic, event_id)` sudah ada di database
5. Jika belum ada (unique), event diproses dan disimpan ke database
6. Jika sudah ada (duplicate), event di-drop tanpa diproses ulang


## 2. KEPUTUSAN DESAIN

### 2.1 Idempotency

**Masalah:** Dalam sistem terdistribusi dengan at-least-once delivery, event yang sama dapat dikirim berkali-kali karena network retry atau publisher yang tidak yakin apakah event sudah diterima (Tanenbaum & Van Steen, 2023).

**Solusi:** Sistem menggunakan **composite key (topic, event_id)** sebagai unique identifier. Setiap event yang masuk dicek di deduplication store:

**Keuntungan:**
- Guarantees exactly-once processing semantics
- Publisher tidak perlu tracking state
- Sistem toleran terhadap network retry

**Trade-off:**
- Overhead check database untuk setiap event
- Membutuhkan storage untuk menyimpan semua event_id yang pernah diproses

### 2.2 Deduplication Store

**Pilihan Teknologi:** SQLite dengan async I/O (aiosqlite)

**Alasan:**
- **Persistence:** Data tetap ada setelah restart (Tanenbaum & Van Steen, 2023)
- **ACID Guarantees:** SQLite menjamin atomicity dan consistency
- **Lightweight:** Cocok untuk single-instance deployment
- **Atomic Insert:** Primary key constraint mencegah race condition

**Schema:**

**Trade-off:**
- SQLite tidak optimal untuk concurrent writes (bottleneck di throughput ~70 events/sec)
- Untuk production dengan multiple instances, Redis atau PostgreSQL lebih cocok

### 2.3 Event Ordering

**Keputusan:** Sistem **TIDAK** menjamin order processing antar-event.

**Alasan:**
- Queue adalah FIFO tapi consumer processing asynchronous
- Timestamp di event hanya untuk audit trail, bukan untuk ordering
- Sesuai dengan pub-sub pattern yang umumnya tidak guarantee order (Tanenbaum & Van Steen, 2023)

**Implikasi:**
- Event dengan timestamp lebih awal bisa diproses setelah event yang lebih baru
- Cocok untuk event-driven systems dimana setiap event independent
- Tidak cocok untuk use case yang memerlukan strict ordering (e.g., financial transactions)

### 2.4 Retry dan Fault Tolerance

**Publisher-side Retry:**
- Publisher bebas retry karena sistem idempotent
- Tidak ada risk duplicate processing

**Consumer Failure Handling:**

**Database Persistence:**
- Volume mount Docker: `/app/data` → `$(pwd)/data`
- Database survive container restart
- Tested: Event lama masih terdeteksi duplikat setelah restart

**Failure Modes:**
- **Queue overflow:** Response 503 Service Unavailable (max queue size: 10000)
- **Database error:** Log error tapi system tetap running
- **Consumer crash:** Event di queue bisa hilang (trade-off: simplicity vs durability)

---

## 3. ANALISIS PERFORMA DAN METRIK

### 3.1 Hasil Stress Testing

**Test Configuration:**
- Total events: 1000
- Duplicate rate: 20% (200 duplicates)
- Expected unique: 800
- Tool: Pytest async client

**Hasil:**
| Metrik | Nilai | Status |
|--------|-------|--------|
| Total events sent | 1000 |
| Received | 1000 |
| Unique processed | 800 |
| Duplicates dropped | 200 |
| Deduplication accuracy | 100% |
| Throughput | 69.5 events/sec | 
| Average latency | 14.39 ms/event |
| Total time | 14.39 seconds |

**Kesimpulan Performa:**
- Deduplication logic bekerja sempurna (100% accuracy)
- Throughput ~70 events/sec memenuhi requirement (>50 events/sec)
- Bottleneck: SQLite async I/O operations

### 3.2 Optimasi yang Dilakukan

**Consumer Loop:**
- Reduced queue timeout: 1.0s → 0.01s (100x faster polling)
- Reduced error sleep: 0.1s → 0.01s
- Changed log level: INFO → DEBUG (reduce I/O overhead)

**Impact:**
- Throughput improvement: ~45 events/sec → ~70 events/sec (+55%)

### 3.3 Skalabilitas

**Current Limitations:**
- Single consumer instance
- SQLite write contention
- In-memory queue (tidak persisten)

**Scaling Options (untuk production):**
1. Replace SQLite → Redis/PostgreSQL
2. Multiple consumer instances dengan distributed lock
3. Persistent queue (RabbitMQ/Kafka)
4. Horizontal scaling dengan consistent hashing

---

## 4. KETERKAITAN KE BAB 1-7 BUKU TEKS

### 4.1 BAB 1: Introduction to Distributed Systems

Sistem ini mengimplementasikan **distributed system** dalam arti expansive view (Tanenbaum & Van Steen, 2023), dimana sistem diperluas dengan komponen-komponen (API, queue, consumer, storage) untuk mencapai goal specific (idempotency dan persistence).

**Karakteristik distributed system yang diterapkan:**
- **Transparency:** Complexity deduplication tersembunyi dari publisher 
- **Scalability:** Arsitektur mendukung horizontal scaling
- **Fault Tolerance:** Persistence guarantee melalui SQLite

### 4.2 BAB 2: Architectures

Sistem menggunakan **layered architecture** (Tanenbaum & Van Steen, 2023):
1. **Presentation Layer:** REST API (FastAPI)
2. **Processing Layer:** Consumer + Queue
3. **Data Layer:** SQLite deduplication store

**Decoupling:**
- Publisher dan consumer dipisahkan oleh queue (asynchronous communication)
- Sesuai dengan prinsip **loose coupling** 

### 4.3 BAB 3: Processes

Sistem mengimplementasikan **asynchronous processing** dengan asyncio (Tanenbaum & Van Steen, 2023):

**Multithreading:**
- Consumer berjalan sebagai background task (coroutine)
- Non-blocking I/O untuk database operations (aiosqlite)

**Concurrency:**
- Queue memungkinkan multiple publishers concurrent access
- SQLite primary key constraint mencegah race condition

### 4.4 BAB 4: Communication

**Communication Pattern:** Request-Response (Tanenbaum & Van Steen, 2023)
- Publisher: HTTP POST request
- API: JSON response (accepted/rejected)

**Message-Oriented Communication:**
- asyncio.Queue sebagai message buffer
- Decoupling producer (API) dan consumer

**Trade-off:**
- Synchronous API (blocking) vs Asynchronous processing (non-blocking)
- Sesuai dengan prinsip **separation of concerns**

### 4.5 BAB 5: Naming

**Naming Scheme:**
- Event identity: `(topic, event_id)` composite key
- Endpoint naming: RESTful convention (`/publish`, `/events`, `/stats`)

**Flat Naming:**
- `event_id` adalah UUID atau string arbitrary (Tanenbaum & Van Steen, 2023)
- No hierarchical structure, purely identifier

### 4.6 BAB 6: Coordination

**Idempotency sebagai Coordination Mechanism:**
- Sistem menggunakan **distributed agreement** untuk menghindari duplicate processing
- SQLite primary key constraint = **distributed lock** untuk preventing race condition

**Clock Synchronization:**
- Timestamp di event hanya untuk logging, bukan untuk coordination
- Sistem tidak bergantung pada global clock 

### 4.7 BAB 7: Consistency and Replication

**Consistency Model:**
- **Strong consistency** di deduplication store (ACID via SQLite)
- Tidak ada replication (single instance)

**Trade-off** (Tanenbaum & Van Steen, 2023):
- Strong consistency → Lower throughput
- No replication → Lower availability tapi simpler design

**Future Enhancement:**
- Multi-master replication dengan eventual consistency
- Consistent hashing untuk distributed dedup store

---

## 5. KESIMPULAN

Sistem Pub-Sub Log Aggregator berhasil mengimplementasikan:
1. ✅ **Idempotency guarantee** dengan deduplication accuracy 100%
2. ✅ **Persistent storage** yang survive restart
3. ✅ **Scalable architecture** dengan clear separation of concerns
4. ✅ **Performance** yang memenuhi requirement (69.5 events/sec)

**Trade-offs yang diambil:**
- Simplicity over throughput (SQLite vs distributed DB)
- Strong consistency over availability
- Single instance over replication

**Lessons Learned:**
- Distributed systems inherently complex (Tanenbaum & Van Steen, 2023)
- Idempotency crucial untuk at-least-once delivery semantics
- Persistence and fault tolerance saling terkait
- Performance trade-off harus measured dan documented

## REFERENSI

van Steen, M., & Tanenbaum, A. S. (2023). Distributed systems (Edisi ke-4). Delft University of Technology.




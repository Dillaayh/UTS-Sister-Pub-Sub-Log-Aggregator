# Pub-Sub Log Aggregator with Idempotent Consumer

## Overview

Sistem ini adalah Pub-Sub Log Aggregator berbasis FastAPI yang menerima event melalui REST API, memproses event secara idempotent (tidak ada duplikasi), dan menyimpan hasil deduplikasi secara persisten menggunakan SQLite.  
Dirancang untuk demonstrasi at-least-once delivery, idempotency, dan persistence pada sistem terdistribusi.

---

## Cara Build & Run

### **A. Jalankan dengan Docker **
### Build & Run Docker Container**
# Masuk ke folder project
cd ~/Documents/uts-aggregator
# Build image
docker build -t uts-aggregator .
# Run container dengan volume mount
docker run -d -p 8080:8080 -v $(pwd)/data:/app/data --name aggregator uts-aggregator
# Cek status
docker ps
**Verifikasi container running:**
CONTAINER ID   IMAGE            STATUS
abc123def456   uts-aggregator   Up 10 seconds (healthy)
## **buka lpcal docs 
- Health check: [http://localhost:8080/](http://localhost:8080/)
- Swagger UI: [http://localhost:8080/docs](http://localhost:8080/docs)

### Test Health Check (GET /)**
{
  "status": "running",
  "app": "Pub-Sub Log Aggregator",
  "version": "1.0.0",
  "message": "Pub-Sub Log Aggregator is running! Visit /docs for API documentation."
}
### **Step 1.3: Cek Stats Awal (GET /stats)*
### **Step 2.1: Publish Event #1**
### **Step 2.3: Cek Stats Setelah Event Pertama**
### **Step 2.4: Cek Events yang Tersimpan**
### **Step 3.1: Publish Event Duplikat (Event #2)**
### * Cek Logs**
docker logs aggregator --tail 20

### **Step 3.3: Verifikasi Stats (Duplicate Dropped)**
### **Step 3.4: Verifikasi Events (Masih 1 Event)**
## **BAGIAN 4: RESTART CONTAINER (PERSISTENCE TEST)**
### **Step 4.1: Stop Container**
docker stop aggregator
### **Step 4.2: Start Container Kembali**
docker start aggregator
### **Step 4.3: Tunggu Startup & Cek Logs**
docker logs aggregator --tail 20
## docker top
docker stop aggregator
## Run all tests
pytest -v
##  Run stress test dengan detail
pytest tests/test_stress.py -v -s

## Asumsi Sistem

- **Event uniqueness** dijamin oleh kombinasi `(topic, event_id)`.
- **Deduplication store** menggunakan SQLite, disimpan di folder `data/` (persisten jika pakai Docker volume).
- **Idempotency**: Event duplikat (dengan event_id sama) tidak akan diproses ulang.
- **At-least-once delivery**: Sistem tetap benar walau event dikirim lebih dari sekali.
- **Persistence**: Data deduplication survive setelah container/server di-restart.
- **Tidak ada autentikasi** (untuk keperluan demo UTS).
- **Batch processing** didukung via endpoint `/publish/batch`.

---

## API Endpoint

| Method | Endpoint         | Deskripsi Singkat                                      |
|--------|------------------|-------------------------------------------------------|
| GET    | `/`              | Health check, status aplikasi                         |
| GET    | `/docs`          | Swagger UI (dokumentasi interaktif)                   |
| POST   | `/publish`       | Kirim single event (JSON)                             |
| POST   | `/publish/batch` | Kirim batch events (array JSON)                       |
| GET    | `/events`        | Ambil semua event yang sudah diproses (opsi filter)   |
| GET    | `/stats`         | Statistik sistem: received, unique, duplicate, uptime |

### **Contoh Request: POST /publish**
{
"topic": "order.created",
"event_id": "order-12345",
"timestamp": "2025-10-21T22:45:00Z",
"source": "demo-client",
"payload": {
"order_id": "12345",
"amount": 199.99,
"customer": "demo-user"
  }
}

## Contoh Penggunaan

1. **Kirim event baru:**  
   - Response: `status: accepted`, event diproses.
2. **Kirim event duplikat (event_id sama):**  
   - Response: `status: accepted`, tapi event tidak diproses ulang (cek /stats dan /events).
3. **Restart container/server:**  
   - Kirim event lama lagi, tetap terdeteksi duplikat (persistence OK).


## File & Folder Penting

- `src/` : Source code utama
- `tests/` : Unit tests & stress test
- `data/` : Database SQLite (persistent)
- `Dockerfile` : Konfigurasi Docker
- `docker-compose.yml` : (opsional) Multi-container setup
- `report.md` : Jawaban teori UTS

---

## Author

- Nama: [Dilla Ayu Puspitasari]
- NIM: [11221031]
- UTS Sistem Terdistribusi 2025


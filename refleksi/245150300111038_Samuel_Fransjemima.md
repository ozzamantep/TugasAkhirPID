# Refleksi Individu

- **NIM**: 245150300111038
- **Nama**: Samuel Fransjemima
- **Peran**: Eksekutor — Ingestion & Streaming (`src/simulator`, `src/bridge`, `src/spark`)

## 1. Kontribusi Utama

Saya bertanggung jawab pada komponen Ingestion & Streaming (src/simulator/, src/bridge/, src/spark/), yang mencakup:

- Simulator Python untuk 24 perangkat di 4 gedung (8 switch, 12 access point, 4 latency probe) dengan pola beban jam kuliah/malam, flash crowd terjadwal berkala maupun manual (`flash_crowd.flag`), mode backfill 7 hari ke MongoDB, serta penyisipan 5 jenis data kotor terkontrol yang dicatat ke injection ledger.
- Ingesti dari Mosquitto MQTT → Bridge Python (`mqtt_to_kafka.py`) → Kafka (KRaft) → Consumer MongoDB (`kafka_to_mongo.py`).
- Spark Structured Streaming (`spark_streaming.py` & `streaming_logic.py`) untuk agregat window 1 & 5 menit, jumlah klien WiFi per gedung, alert SLA (latensi p95 > 100 ms, packet loss > 2%), heartbeat timeout > 2 menit, dan deteksi anomali trafik (moving average 1 jam ± 3 std) ke PostgreSQL `streaming.*`, serta unit test kasus tepi di `tests/`.

## 2. Kendala yang Dihadapi & Solusi

- **Kendala 1 (`AnalysisException` di Spark Streaming):** Pemakaian `countDistinct` untuk menghitung jumlah access point pada streaming DataFrame ditolak oleh Spark. **Solusi:** Menggantinya dengan `approx_count_distinct`.
- **Kendala 2 (Window awal & warm-up anomali):** Saat startup, window awal yang belum menerima pesan AP membuat jumlah klien WiFi terbaca 0, dan panel anomali trafik kosong jika belum ada lonjakan. **Solusi:** Menambahkan jadwal flash crowd otomatis berkala (`FLASH_CROWD_EVERY_MIN`, `FLASH_CROWD_DURATION_MIN`) setelah fase warm-up normal, serta memfilter `total_wifi_clients > 0` di query tampilan.

## 3. Pembelajaran

- Memahami cara kerja decoupling ingesti data menggunakan MQTT dan Kafka sehingga data mentah tetap aman tersimpan di MongoDB sementara Spark memproses agregasi real-time secara paralel.
- Memahami pentingnya seed deterministik dan injection ledger untuk mengaudit efektivitas penanganan data kotor, serta memisahkan logika murni (`streaming_logic.py`, `generator.py`) agar mudah diuji melalui unit test tanpa harus menyalakan seluruh container Docker.

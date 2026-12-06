# Skrip Demo Video 5 Menit — Topik 5 Varian B (Jaringan Kampus)

## Persiapan Sebelum Merekam (Jangan Direkam)

1. Pastikan Docker Desktop menyala (*Engine running*), lalu jalankan dari folder `PID-D-008`:
   ```powershell
   copy .env.example .env
   docker compose up -d --build
   ```
2. Tunggu **~3 menit** hingga seluruh 11 container sehat, Spark selesai *warm-up*, dan Airflow DAG `campus_telemetry_etl` berstatus `success`.
3. Siapkan 3 tab browser + `slides.pdf` terbuka:
   - **Tab 1 — Grafana Real-Time**: `http://localhost:3000/d/campus-realtime-wib` (`admin` / `admin`)
   - **Tab 2 — Grafana Historis**: `http://localhost:3000/d/campus-historical-wib`
   - **Tab 3 — Airflow UI**: `http://localhost:8080/dags/campus_telemetry_etl/grid` (`admin` / `admin`)

---

## 1. `[00:00 – 00:45]` Pembukaan & Arsitektur

- **Layar**: Tampilkan `slides.pdf` (Slide 1–2), lalu pindah ke terminal.
- **Perintah**:
  ```powershell
  docker compose ps
  ```
- **Narasi singkat**:
  > "Halo, kami dari kelompok PID-D-008 (Samuel Fransjemima, Ryan Fadhlurrahman, dan Muhammad Dzakwan Ikram) mempresentasikan Proyek Akhir PID Topik 5 Varian B: Jaringan Kampus. Sistem ini memantau 24 perangkat jaringan (8 switch, 12 access point, 4 probe latensi) di 4 gedung kampus dan berjalan penuh dengan satu perintah `docker compose up`. Terlihat di `docker compose ps`, seluruh 11 layanan mulai dari Mosquitto, Kafka, MongoDB, MySQL, Spark, Airflow, PostgreSQL, hingga Grafana aktif dan *healthy*."

---

## 2. `[00:45 – 01:45]` Ingestion, Raw Storage & Master Data

- **Layar**: Terminal PowerShell.
- **Perintah**:
  ```powershell
  docker logs pid-simulator --tail 6
  docker logs pid-bridge --tail 6
  docker exec pid-mongodb mongosh --quiet campus_raw --eval "db.raw_telemetry.countDocuments()"
  docker exec pid-mysql mysql -u pid_mysql -ppid_mysql_secret campus_master -e "SELECT device_type, COUNT(*) FROM devices GROUP BY device_type;"
  ```
- **Narasi singkat**:
  > "Simulator Python mengirim telemetri *real-time* sekitar 1 pesan/detik/perangkat ke Mosquitto MQTT, lalu diteruskan oleh Bridge ke Kafka dan disimpan mentah ke MongoDB bersama data *backfill* 7 hari (lebih dari 230 ribu dokumen). Simulator juga menyisipkan 5 jenis data kotor secara terkontrol dan mencatatnya ke *injection ledger*. Sementara itu, MySQL menyimpan data master gedung, 24 perangkat, dan ambang batas SLA."

---

## 3. `[01:45 – 03:00]` Spark Structured Streaming & Tantangan Signature

- **Layar**: Buka **Tab 1 (Grafana Real-Time)**, lalu jalankan perintah pemicu *flash crowd* di terminal dan kembali ke Grafana (tunggu 15–20 detik agar *auto-refresh* 10 detik memperbarui panel).
- **Perintah**:
  ```powershell
  docker exec pid-simulator touch /shared/ledger/flash_crowd.flag
  ```
  *(Opsional setelah alert muncul, matikan kembali: `docker exec pid-simulator rm -f /shared/ledger/flash_crowd.flag`)*
- **Narasi singkat**:
  > "Di dasbor *real-time* (zona waktu WIB), Spark Structured Streaming menghitung agregat window 1 dan 5 menit serta jumlah klien WiFi per gedung. Terlihat garis merah ambang SLA pada latensi p95 **100 ms** dan *packet loss* **2%**. Saat kita picu simulasi *flash crowd* pendaftaran KRS, trafik dan latensi melonjak sehingga muncul alert `SLA_LATENCY_P95`, `SLA_PACKET_LOSS`, `HEARTBEAT_MISSING`, dan deteksi **Anomali Trafik** berbasis rata-rata bergerak 1 jam ± 3 standar deviasi pada tabel di bawah."

---

## 4. `[03:00 – 04:15]` Airflow ETL, Data Quality & Data Warehouse

- **Layar**: Buka **Tab 3 (Airflow UI)** sebentar, lalu pindah ke **Tab 2 (Grafana Historis 7 Hari)**.
- **Narasi singkat**:
  > "Untuk pemrosesan *batch*, Airflow DAG `campus_telemetry_etl` berjalan terjadwal menjalankan ETL Pandas, membersihkan 5 jenis data kotor, dan mengisi *star schema* PostgreSQL. Di dasbor historis 7 hari, kita bisa melihat:
  > 1. **Gedung Paling Bermasalah**: `BLD-FEB` dan `BLD-RECT` berada di peringkat teratas berdasarkan jumlah window pelanggaran SLA, durasi menit, dan total alert.
  > 2. **Tren Ketersediaan SLA Harian**: penurunan terlihat pada tanggal skenario *flash crowd* KRS dan kongesti lokal.
  > 3. **Trafik per Jam**: `BLD-RECT` lebih tinggi karena memakai switch inti 10 Gbps dibanding switch fakultas 1 Gbps.
  > 4. **Kualitas Data (Disisipkan vs Tertangkap)**: kelima jenis data kotor (`counter_reset`, `duplicate_message`, `inconsistent_unit`, `missing_heartbeat`, `out_of_range`) berhasil ditangkap dan ditangani dengan tingkat tangkapan 98%–100%."

---

## 5. `[04:15 – 05:00]` Penutup & Kesimpulan

- **Layar**: Tampilkan `slides.pdf` (Slide 5–6).
- **Narasi singkat**:
  > "Sebagai kesimpulan, *pipeline* berhasil mendeteksi beban jam kuliah 2,45x lebih tinggi dari malam hari, mengidentifikasi gedung paling terbebani, dan mengukur dampak *flash crowd* terhadap kepatuhan SLA harian. Seluruh kode, dokumentasi, dan *provisioning* tersedia di repositori dan dapat dijalankan ulang dari nol dengan `docker compose up`. Terima kasih."

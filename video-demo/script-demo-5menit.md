# Skrip Demo Video 5 Menit — Topik 5 Varian B (Jaringan Kampus)

## Pembagian Pembicara (Sesuai Peran)

- **Muhammad Dzakwan Ikram** (`245150301111019`, *Finisher*): Pembukaan & Arsitektur (`00:00–00:45`), Airflow ETL & Data Quality (`03:00–03:35`), Penutup (`04:15–05:00`).
- **Samuel Fransjemima** (`245150300111038`, *Eksekutor*): Ingestion & Raw Storage (`00:45–01:45`), Spark Streaming & Pemicu Flash Crowd (`01:45–02:25`).
- **Ryan Fadhlurrahman** (`245150307111048`, *Kreatif*): Dashboard Grafana Real-Time (`02:25–03:00`), Dashboard Grafana Historis 7 Hari (`03:35–04:15`).

---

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
- **Pembicara — Dzakwan**:
  > "Halo, kami dari kelompok PID-D-008: saya Muhammad Dzakwan Ikram, bersama Samuel Fransjemima dan Ryan Fadhlurrahman, mempresentasikan Proyek Akhir PID Topik 5 Varian B: Jaringan Kampus. Sistem ini memantau 24 perangkat jaringan (8 switch, 12 access point, 4 probe latensi) di 4 gedung kampus dan berjalan penuh dengan satu perintah `docker compose up`. Terlihat di `docker compose ps`, seluruh 11 layanan mulai dari Mosquitto, Kafka, MongoDB, MySQL, Spark, Airflow, PostgreSQL, hingga Grafana aktif dan *healthy*."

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
- **Pembicara — Samuel**:
  > "Saya Samuel, bagian Ingestion & Streaming. Simulator Python mengirim telemetri *real-time* sekitar 1 pesan/detik/perangkat ke Mosquitto MQTT, lalu diteruskan oleh Bridge ke Kafka dan disimpan mentah ke MongoDB bersama data *backfill* 7 hari (lebih dari 230 ribu dokumen). Simulator juga menyisipkan 5 jenis data kotor secara terkontrol dan mencatatnya ke *injection ledger*, sementara data master gedung, 24 perangkat, dan ambang SLA tersimpan di MySQL."

---

## 3. `[01:45 – 03:00]` Spark Structured Streaming & Dashboard Real-Time

- **Layar**: Buka **Tab 1 (Grafana Real-Time)**, lalu jalankan perintah pemicu *flash crowd* di terminal dan kembali ke Grafana (tunggu 15–20 detik agar *auto-refresh* 10 detik memperbarui panel).
- **Perintah**:
  ```powershell
  docker exec pid-simulator touch /shared/ledger/flash_crowd.flag
  ```
  *(Opsional setelah alert muncul, matikan kembali: `docker exec pid-simulator rm -f /shared/ledger/flash_crowd.flag`)*
- **Pembicara — Samuel (`01:45 – 02:25`)**:
  > "Untuk pemrosesan *streaming*, Spark Structured Streaming membaca data dari Kafka, membersihkan satuan bps/Mbps dan duplikat, lalu menghitung agregat window 1 dan 5 menit serta mendeteksi *heartbeat timeout* > 2 menit. Sekarang kita picu simulasi *flash crowd* pendaftaran KRS untuk melihat lonjakan trafik dan pelanggaran SLA secara langsung."
- **Pembicara — Ryan (`02:25 – 03:00`)**:
  > "Saya Ryan, bagian Dashboard. Di dasbor Grafana Real-Time (zona waktu WIB) terlihat grafik trafik masuk, jumlah klien WiFi per gedung, serta garis merah ambang SLA pada latensi p95 **100 ms** dan *packet loss* **2%**. Setelah *flash crowd* aktif, tabel **Alert Real-Time** langsung menampilkan `SLA_LATENCY_P95`, `SLA_PACKET_LOSS`, `HEARTBEAT_MISSING`, dan tabel **Anomali Trafik** berbasis rata-rata bergerak 1 jam ± 3 standar deviasi."

---

## 4. `[03:00 – 04:15]` Airflow ETL, Data Quality & Dashboard Historis

- **Layar**: Buka **Tab 3 (Airflow UI)** sebentar (`03:00–03:35`), lalu pindah ke **Tab 2 (Grafana Historis 7 Hari)** (`03:35–04:15`).
- **Pembicara — Dzakwan (`03:00 – 03:35`)**:
  > "Untuk jalur *batch*, Airflow DAG `campus_telemetry_etl` berjalan terjadwal menjalankan ETL Pandas dari MongoDB dan master MySQL, mendeteksi serta menangani 5 jenis data kotor, lalu mengisi *star schema* PostgreSQL. Pada tabel rekonsiliasi **Kualitas Data (Disisipkan vs Tertangkap)**, kelima jenis data kotor (`counter_reset`, `duplicate_message`, `inconsistent_unit`, `missing_heartbeat`, `out_of_range`) tertangkap dan ditangani dengan tingkat tangkapan 98%–100%."
- **Pembicara — Ryan (`03:35 – 04:15`)**:
  > "Di dasbor Historis 7 Hari, tiga panel utama langsung menjawab kebutuhan operasional: pertama, **Gedung Paling Bermasalah** menempatkan `BLD-FEB` dan `BLD-RECT` di peringkat teratas berdasarkan jumlah window melanggar, durasi menit, dan total alert; kedua, **Tren Ketersediaan SLA Harian** memperlihatkan penurunan pada tanggal skenario *flash crowd* dan kongesti lokal; ketiga, **Trafik per Jam** menunjukkan `BLD-RECT` lebih tinggi karena kapasitas switch inti 10 Gbps dibanding 1 Gbps di gedung fakultas."

---

## 5. `[04:15 – 05:00]` Penutup & Kesimpulan

- **Layar**: Tampilkan `slides.pdf` (Slide 5–6).
- **Pembicara — Dzakwan**:
  > "Sebagai kesimpulan, *pipeline* berhasil mendeteksi beban jam kuliah 2,45x lebih tinggi dari malam hari, mengidentifikasi gedung paling bermasalah, dan mengukur dampak *flash crowd* terhadap kepatuhan SLA harian. Seluruh kode, dokumentasi, dan *provisioning* tersedia di repositori dan dapat dijalankan ulang dari nol dengan `docker compose up`. Terima kasih."

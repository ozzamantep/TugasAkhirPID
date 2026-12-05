# Refleksi Individu

- **NIM**: 245150301111019
- **Nama**: Muhammad Dzakwan Ikram
- **Peran**: Finisher — Storage & Warehouse + Orchestration & Data Quality (`src/sql`, `src/dags`, ETL) serta `docker-compose.yml`, `README.md`, `laporan.md`, `slides.pdf`

## 1. Kontribusi Utama

Saya bertanggung jawab sebagai **Finisher** pada komponen **Storage & Warehouse**, **Orchestration & Data Quality**, serta integrasi dan dokumentasi akhir:

- **Master Data & Star Schema (`src/sql/`)**: Merancang skema MySQL (`buildings`, `devices`, `sla_thresholds` untuk 24 perangkat di 4 gedung) dan PostgreSQL (`streaming.*` + *star schema* `warehouse.*`: `dim_building`, `dim_device`, `dim_time`, `dim_alert_type`, `fact_device_metric_hourly`, `fact_sla_window`, `fact_alert`, serta `dq_reconciliation`).
- **Airflow DAG & Data Quality (`src/dags/`, `tests/test_etl_logic.py`)**: Membangun DAG `campus_telemetry_etl` dengan ETL Pandas (`etl_logic.py`) untuk mendeteksi dan menangani 5 jenis data kotor (`counter_reset`, `duplicate_message`, `inconsistent_unit`, `missing_heartbeat`, `out_of_range`), merekonsiliasi terhadap *injection ledger* (*disisipkan vs tertangkap*), dan memuat *star schema*.
- **Integrasi & Dokumentasi**: Menyusun `docker-compose.yml` (11 layanan dengan `healthcheck`, `depends_on`, dan init otomatis), `.env.example`, `README.md`, `laporan.md`, dan `slides.pdf`.

## 2. Kendala yang Dihadapi & Solusi

- **Kendala 1 (Peringkat gedung sempat seri & anomali trafik 10x)**: Saat investigasi *warehouse*, keempat gedung sempat seri di 10 window melanggar karena skenario *flash crowd* *backfill* dipicu seragam, sedangkan trafik `BLD-RECT` ~10x gedung lain karena `SW-RECT-01/02` berkapasitas 10 Gbps (`10000` Mbps) dibanding 1 Gbps (`1000` Mbps) di fakultas. **Solusi**: Membedakan kongesti lokal per gedung di simulator *backfill* serta menambahkan metrik pembeda (durasi pelanggaran, %, total alert) dan catatan kapasitas pada dasbor dan laporan.
- **Kendala 2 (Reprodusibilitas *clean-slate* `docker compose up`)**: Memastikan Spark tidak gagal mengunduh JAR saat *startup* dan Airflow langsung mengisi *warehouse* tanpa intervensi manual. **Solusi**: Mem-pre-bake JAR Kafka di `src/spark/Dockerfile`, membuat `airflow-init` + *auto-trigger* DAG `campus_telemetry_etl`, dan memverifikasi dari *clean clone* hingga seluruh layanan sehat.

## 3. Pembelajaran

- Memahami cara merancang *star schema* dan ETL berbasis Pandas agar mampu menjawab pertanyaan bisnis 7 hari (gedung paling bermasalah dan tren ketersediaan SLA harian) dengan cepat dan konsisten.
- Memahami pentingnya rekonsiliasi *data quality* (*disisipkan vs tertangkap*) serta pengujian *end-to-end* dari *clean clone* untuk memastikan sistem benar-benar *reproducible* di komputer dosen.

# Refleksi Individu

- **NIM**: 245150307111048
- **Nama**: Ryan Fadhlurrahman
- **Peran**: Kreatif / Pencetus Ide — Dashboard & Integration (`src/dashboard`)

## 1. Kontribusi Utama

Saya bertanggung jawab pada komponen Dashboard & Integration (`src/dashboard/`), meliputi:

- Menyiapkan provisioning otomatis Grafana (`provisioning/datasources/postgres.yml` dan `provisioning/dashboards/dashboards.yml`) agar datasource Postgres-Campus dan kedua dasbor langsung termuat saat `docker compose up` tanpa setup manual.
- Merancang dasbor Real-Time (`realtime-campus-telemetry.json`) berbahasa Indonesia (WIB) untuk memantau trafik 1 menit, klien WiFi per gedung, latensi p95 (garis batas SLA 100 ms), packet loss (garis batas SLA 2%), tabel Alert Real-Time, dan Anomali Trafik (moving average 1 jam ± 3 std).
- Merancang dasbor Historis 7 Hari (`historical-campus-warehouse.json`) yang menampilkan peringkat gedung paling bermasalah (jumlah window melanggar, durasi menit, % melanggar, total alert, rata-rata p95), tren ketersediaan SLA harian per gedung, trafik per jam, serta tabel Kualitas Data (Disisipkan vs Tertangkap).

## 2. Kendala yang Dihadapi & Solusi

- **Kendala 1 (Offset waktu +7 jam ganda pada `waktu_wib`)**: Query `TIMESTAMPTZ AT TIME ZONE 'Asia/Jakarta'` di PostgreSQL mengubah tipe menjadi `TIMESTAMP WITHOUT TIME ZONE`, lalu Grafana menambah +7 jam lagi karena timezone dasbor disetel `Asia/Jakarta`. **Solusi**: Mengembalikan kolom `TIMESTAMPTZ` mentah (`alert_time`, `detected_at`) dan membiarkan Grafana yang mengonversi ke WIB.
- **Kendala 2 (Kolom tabel terpotong & angka 0 klien WiFi saat startup)**: Tabel berlebar setengah layar memotong kolom `nama_gedung`/`pesan`, dan window awal Spark tanpa pesan AP memunculkan nilai 0. **Solusi**: Mengubah panel tabel menjadi full-width (`w: 24`) dengan `custom.width` tiap kolom, serta menambahkan filter `total_wifi_clients > 0`.

## 3. Pembelajaran

- Memahami konsep provisioning as code di Grafana (YAML + JSON) supaya dasbor langsung siap pakai dan reproducible di mesin lain.
- Memahami perbedaan penyimpanan UTC (`TIMESTAMPTZ`) dengan tampilan lokal WIB di lapisan visualisasi, serta pentingnya memilih kolom peringkat yang jelas (durasi, persentase, dan jumlah alert) agar perbandingan antar gedung mudah dibaca.

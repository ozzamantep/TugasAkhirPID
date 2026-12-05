# Dashboard & Integration (`src/dashboard`)

Komponen ini menyediakan provisioning otomatis Grafana dan definisi dasbor untuk pemantauan jaringan kampus (WIB / `Asia/Jakarta`).

## Struktur Direktori

- `provisioning/datasources/postgres.yml`: Konfigurasi datasource PostgreSQL (`Postgres-Campus`, UID `postgres-campus`) menggunakan environment variable `POSTGRES_USER`, `POSTGRES_PASSWORD`, dan `POSTGRES_DB`.
- `provisioning/dashboards/dashboards.yml`: Provider file yang memuat seluruh dasbor dari `/var/lib/grafana/dashboards` ke folder `Jaringan Kampus (PID Topik 5)`.
- `dashboards/realtime-campus-telemetry.json`: Dasbor pemantauan real-time (window 1 menit & 5 menit dari skema `streaming.*`, alert real-time, serta anomali trafik).
- `dashboards/historical-campus-warehouse.json`: Dasbor analitik historis 7 hari dan kepatuhan SLA dari skema `warehouse.*` beserta tabel rekonsiliasi kualitas data.

## Konvensi Timezone & Tag

- **Timezone (`Asia/Jakarta`)**: Kolom waktu dari PostgreSQL dikembalikan sebagai `TIMESTAMPTZ` (UTC) sehingga Grafana melakukan konversi ke WIB di lapisan visualisasi tanpa offset ganda.
- **Tag Dasbor**: `campus`, `network`, `wib`, ditambah `realtime` atau `warehouse` sesuai jenis dasbor.
- **Shared Crosshair (`graphTooltip: 1`)**: Kursor pada panel time-series disinkronkan antar grafik untuk memudahkan korelasi lonjakan trafik, latensi, dan packet loss.
- **Batas SLA Visual**: Latensi p95 (`100 ms`) dan packet loss maksimum (`2%`) pada dasbor real-time.

## Referensi UID & Folder Grafana

- **Folder**: `Jaringan Kampus (PID Topik 5)`
- **Datasource UID**: `postgres-campus`
- **Dashboard UID**: `campus-realtime-wib` (Real-Time) dan `campus-historical-wib` (Historis 7 Hari)
- **Rentang Waktu & Refresh**: Real-Time (`now-1h` s.d. `now`, refresh `10s`) dan Historis 7 Hari (`now-7d` s.d. `now`, refresh `1m`)

## Validasi JSON

Pastikan setiap perubahan pada file dasbor tetap valid secara sintaks:

```bash
python -m json.tool src/dashboard/dashboards/realtime-campus-telemetry.json > /dev/null
python -m json.tool src/dashboard/dashboards/historical-campus-warehouse.json > /dev/null
```

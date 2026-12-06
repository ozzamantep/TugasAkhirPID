-- Verification Queries for Campus Network Telemetry Data Warehouse (Topic 5 Variant B)

-- 1. Lecture hours vs non-lecture hours traffic and WiFi client load
SELECT
    t.is_lecture_hour,
    ROUND(AVG(f.avg_port_in_mbps)::numeric, 2) AS avg_mbps,
    ROUND(AVG(f.avg_clients)::numeric, 1) AS avg_clients_per_ap
FROM warehouse.fact_device_metric_hourly f
JOIN warehouse.dim_time t ON f.time_key = t.time_key
GROUP BY t.is_lecture_hour
ORDER BY t.is_lecture_hour DESC;

-- 2. Most problematic buildings over 7 days (SLA violations, duration, alerts, p95 latency)
WITH alert_counts AS (
    SELECT building_key, COUNT(*) AS total_alert
    FROM warehouse.fact_alert
    GROUP BY building_key
)
SELECT
    b.building_id AS kode_gedung,
    b.building_name AS nama_gedung,
    COUNT(*) FILTER (WHERE NOT f.is_sla_compliant) AS window_melanggar,
    (COUNT(*) FILTER (WHERE NOT f.is_sla_compliant) * 5) AS durasi_menit,
    ROUND(100.0 * COUNT(*) FILTER (WHERE NOT f.is_sla_compliant) / COUNT(*), 2) AS pct_melanggar,
    ROUND(100.0 * SUM(CASE WHEN f.is_sla_compliant THEN 1 ELSE 0 END) / COUNT(*), 2) AS sla_patuh_pct,
    COALESCE(a.total_alert, 0) AS total_alert,
    ROUND(AVG(f.p95_latency_ms)::numeric, 2) AS rata_p95_ms
FROM warehouse.fact_sla_window f
JOIN warehouse.dim_building b ON f.building_key = b.building_key
LEFT JOIN alert_counts a ON a.building_key = b.building_key
GROUP BY b.building_id, b.building_name, a.total_alert
ORDER BY window_melanggar DESC, total_alert DESC, rata_p95_ms DESC;

-- 3. Daily SLA availability trend per building (WIB)
SELECT
    f.date_wib,
    b.building_id,
    COUNT(*) FILTER (WHERE NOT f.is_sla_compliant) AS pelanggaran,
    ROUND(100.0 * SUM(CASE WHEN f.is_sla_compliant THEN 1 ELSE 0 END) / COUNT(*), 2) AS sla_pct
FROM warehouse.fact_sla_window f
JOIN warehouse.dim_building b ON f.building_key = b.building_key
GROUP BY f.date_wib, b.building_id
ORDER BY f.date_wib, b.building_id;

-- 4. Data Quality reconciliation summary (injected vs caught)
SELECT
    anomaly_type,
    disisipkan_count,
    tertangkap_count,
    ditangani_count,
    capture_rate_pct
FROM warehouse.dq_reconciliation
ORDER BY run_timestamp_utc DESC, anomaly_type;

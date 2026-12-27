-- Idempotent Silver -> Gold SQL transformations using CTEs & analytical window functions.
-- Safe to re-run after any batch without creating duplicate rows or drifting aggregates.

DELETE FROM gold_tool_hourly_kpis;

INSERT INTO gold_tool_hourly_kpis
WITH hourly_base AS (
    SELECT
        tool_id,
        fab_line,
        event_hour,
        COUNT(*)::INTEGER AS sample_count,
        ROUND(AVG(temperature_c), 3) AS avg_temperature_c,
        ROUND(AVG(pressure_mbar), 3) AS avg_pressure_mbar,
        ROUND(AVG(defect_density), 4) AS avg_defect_density,
        ROUND(AVG(yield_pct), 3) AS avg_yield_pct
    FROM silver_telemetry
    GROUP BY tool_id, fab_line, event_hour
),
windowed AS (
    SELECT
        *,
        -- Trailing 12-hour baseline excluding current hour (prevents anomaly from masking itself)
        ROUND(AVG(avg_temperature_c) OVER (
            PARTITION BY tool_id ORDER BY event_hour
            ROWS BETWEEN 12 PRECEDING AND 1 PRECEDING
        ), 3) AS rolling_temp_mean,
        ROUND(STDDEV_SAMP(avg_temperature_c) OVER (
            PARTITION BY tool_id ORDER BY event_hour
            ROWS BETWEEN 12 PRECEDING AND 1 PRECEDING
        ), 4) AS rolling_temp_std,
        ROUND(AVG(avg_yield_pct) OVER (
            PARTITION BY tool_id ORDER BY event_hour
            ROWS BETWEEN 12 PRECEDING AND 1 PRECEDING
        ), 3) AS rolling_yield_mean,
        ROUND(STDDEV_SAMP(avg_yield_pct) OVER (
            PARTITION BY tool_id ORDER BY event_hour
            ROWS BETWEEN 12 PRECEDING AND 1 PRECEDING
        ), 4) AS rolling_yield_std,
        ROUND(AVG(avg_defect_density) OVER (
            PARTITION BY tool_id ORDER BY event_hour
            ROWS BETWEEN 12 PRECEDING AND 1 PRECEDING
        ), 4) AS rolling_defect_mean,
        ROUND(STDDEV_SAMP(avg_defect_density) OVER (
            PARTITION BY tool_id ORDER BY event_hour
            ROWS BETWEEN 12 PRECEDING AND 1 PRECEDING
        ), 4) AS rolling_defect_std
    FROM hourly_base
)
SELECT
    tool_id,
    fab_line,
    event_hour,
    sample_count,
    avg_temperature_c,
    avg_pressure_mbar,
    avg_defect_density,
    avg_yield_pct,
    rolling_temp_mean,
    rolling_temp_std,
    rolling_yield_mean,
    rolling_yield_std,
    rolling_defect_mean,
    rolling_defect_std
FROM windowed;

DELETE FROM gold_daily_yield_summary;

INSERT INTO gold_daily_yield_summary
SELECT
    event_date,
    fab_line,
    COUNT(*)::INTEGER AS total_events,
    COUNT(DISTINCT lot_id)::INTEGER AS distinct_lots,
    ROUND(AVG(yield_pct), 3) AS avg_yield_pct,
    ROUND(MIN(yield_pct), 3) AS min_yield_pct,
    ROUND(AVG(defect_density), 4) AS avg_defect_density,
    ROUND(AVG(temperature_c), 3) AS avg_temperature_c
FROM silver_telemetry
GROUP BY event_date, fab_line
ORDER BY event_date, fab_line;

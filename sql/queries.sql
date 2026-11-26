SELECT customer_id, timestamp, heart_rate
FROM heartbeats
ORDER BY timestamp DESC
LIMIT 10;

SELECT
    customer_id,
    COUNT(*) AS readings,
    ROUND(AVG(heart_rate), 1) AS avg_heart_rate,
    MIN(heart_rate) AS min_heart_rate,
    MAX(heart_rate) AS max_heart_rate
FROM heartbeats
GROUP BY customer_id
ORDER BY customer_id;

SELECT customer_id, timestamp, heart_rate
FROM heartbeats
WHERE customer_id = 1
  AND timestamp >= NOW() - INTERVAL '10 minutes'
ORDER BY timestamp DESC
LIMIT 10;

SELECT
    date_trunc('hour', timestamp) AS hour_start,
    COUNT(*) AS readings,
    ROUND(AVG(heart_rate), 1) AS avg_heart_rate
FROM heartbeats
GROUP BY hour_start
ORDER BY hour_start DESC;

SELECT
    date_trunc('minute', timestamp) AS minute_start,
    customer_id,
    ROUND(AVG(heart_rate), 1) AS avg_heart_rate
FROM heartbeats
WHERE timestamp >= NOW() - INTERVAL '10 minutes'
GROUP BY minute_start, customer_id
ORDER BY minute_start DESC, customer_id
LIMIT 15;

SELECT
    ROUND(AVG(EXTRACT(EPOCH FROM (ingested_at - timestamp)))::numeric, 3) AS avg_delay_seconds,
    ROUND(MAX(EXTRACT(EPOCH FROM (ingested_at - timestamp)))::numeric, 3) AS max_delay_seconds
FROM heartbeats;
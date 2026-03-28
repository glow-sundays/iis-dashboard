-- ─────────────────────────────────────────────────────────
-- IIS 로그 스트림 정의
-- ─────────────────────────────────────────────────────────
CREATE STREAM IF NOT EXISTS iis_logs_raw (
    timestamp   VARCHAR,
    method      VARCHAR,
    uri         VARCHAR,
    status      INT,
    time_taken  INT,        -- ms
    client_ip   VARCHAR,
    server_ip   VARCHAR,
    user_agent  VARCHAR,
    bytes_sent  INT
) WITH (
    KAFKA_TOPIC = 'iis-logs-raw',
    VALUE_FORMAT = 'JSON',
    TIMESTAMP = 'timestamp',
    TIMESTAMP_FORMAT = 'yyyy-MM-dd HH:mm:ss'
);


-- ─────────────────────────────────────────────────────────
-- 1. 1분 단위 전체 요청수 / 평균 응답시간
-- ─────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS stats_per_minute AS
SELECT
    WINDOWSTART                        AS window_start,
    COUNT(*)                           AS total_requests,
    AVG(time_taken)                    AS avg_response_ms,
    SUM(CASE WHEN status >= 500 THEN 1 ELSE 0 END) AS error_count_5xx,
    SUM(CASE WHEN status >= 400 AND status < 500 THEN 1 ELSE 0 END) AS error_count_4xx
FROM iis_logs_raw
WINDOW TUMBLING (SIZE 1 MINUTE)
GROUP BY 1
EMIT CHANGES;


-- ─────────────────────────────────────────────────────────
-- 2. URI별 요청수 (Top URL)
-- ─────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS stats_per_uri AS
SELECT
    uri,
    COUNT(*)        AS request_count,
    AVG(time_taken) AS avg_response_ms
FROM iis_logs_raw
WINDOW TUMBLING (SIZE 5 MINUTES)
GROUP BY uri
EMIT CHANGES;


-- ─────────────────────────────────────────────────────────
-- 3. HTTP 상태코드별 분포
-- ─────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS stats_per_status AS
SELECT
    status,
    COUNT(*) AS cnt
FROM iis_logs_raw
WINDOW TUMBLING (SIZE 1 MINUTE)
GROUP BY status
EMIT CHANGES;


-- ─────────────────────────────────────────────────────────
-- 4. IP별 요청수 (의심 IP 탐지)
-- ─────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS stats_per_ip AS
SELECT
    client_ip,
    COUNT(*) AS request_count
FROM iis_logs_raw
WINDOW TUMBLING (SIZE 1 MINUTE)
GROUP BY client_ip
EMIT CHANGES;


-- ─────────────────────────────────────────────────────────
-- 5. 이상 감지: 1분 내 100건 이상 요청 IP → iis-alerts
-- ─────────────────────────────────────────────────────────
CREATE STREAM IF NOT EXISTS iis_alerts AS
SELECT
    client_ip,
    COUNT(*) AS request_count,
    'HIGH_REQUEST_RATE' AS alert_type
FROM iis_logs_raw
WINDOW TUMBLING (SIZE 1 MINUTE)
GROUP BY client_ip
HAVING COUNT(*) > 100
EMIT CHANGES;


-- ─────────────────────────────────────────────────────────
-- 6. 이상 감지: 500 에러 급증 (1분 내 50건 이상)
-- ─────────────────────────────────────────────────────────
CREATE STREAM IF NOT EXISTS iis_alerts_5xx AS
SELECT
    uri,
    COUNT(*) AS error_count,
    '5XX_SPIKE' AS alert_type
FROM iis_logs_raw
WHERE status >= 500
WINDOW TUMBLING (SIZE 1 MINUTE)
GROUP BY uri
HAVING COUNT(*) > 50
EMIT CHANGES;

-- Phase 2.2 Stream Analytics query (Track ODD)
-- Input alias:  [eventhub-input]  (Event Hubs, JSON, UTF-8)
-- Output alias: [streaming-sink]  (ADLS Gen2 container streaming-sink, JSON
--               line separated, path pattern {date}/{time}, date YYYY/MM/DD, time HH)
--
-- Event time comes from the producer's event_timestamp (TIMESTAMP BY), and the
-- 10-second tumbling window groups events by category.
--   EventVolume    = number of events in the window
--   AvgMetricValue = mean normalised customer satisfaction, (satisfaction - 3) / 2, range -1 to 1
--   MaxLatencyMs   = highest simulated page-response latency in the window
SELECT
    DATEADD(second, -10, System.Timestamp()) AS window_start,
    System.Timestamp() AS window_end,
    category,
    COUNT(*) AS EventVolume,
    AVG(metric_value) AS AvgMetricValue,
    MAX(latency_ms) AS MaxLatencyMs
INTO
    [streaming-sink]
FROM
    [eventhub-input] TIMESTAMP BY event_timestamp
GROUP BY
    category,
    TUMBLINGWINDOW(second, 10)

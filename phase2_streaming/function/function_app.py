"""Phase 2.3 serverless validation function (Track ODD).

Runs on Azure Functions (Python v2 programming model, Linux Consumption plan).
Triggered when Stream Analytics writes or appends a window file to the
ADLS Gen2 container streaming-sink. Because that storage account has a
hierarchical namespace, the trigger is the Event Grid-based blob trigger
(source="EventGrid"), which Microsoft requires for such accounts.

For every window line in the file:
  * AvgMetricValue < 0  -> LOW_SATISFACTION_ALERT (warning log)
  * otherwise           -> WINDOW_OK (info log)
Each log line carries a JSON payload (structured telemetry) that Application
Insights stores in the traces table.

COURSEWORK THRESHOLD, NOT AN OBSERVED OPERATIONAL POLICY: AvgMetricValue < 0
means the window's average satisfaction is below 3 out of 5. The value comes
from the brief, not from any real business rule.

Stream Analytics appends to the same file, so a file can trigger the function
more than once. Each alert has a stable alert_id (category | window_end), so a
repeated alert is recognised and counted once in the Application Insights query.
"""

import json
import logging

import azure.functions as func

ALERT_THRESHOLD = 0.0  # coursework threshold (brief, Task 2.3)

app = func.FunctionApp()


@app.blob_trigger(arg_name="window_blob",
                  path="streaming-sink/{name}",
                  connection="STREAMING_STORAGE",
                  source="EventGrid")
def validate_window(window_blob: func.InputStream):
    blob_name = window_blob.name
    text = window_blob.read().decode("utf-8")
    windows = alerts = parse_errors = 0

    for line_no, line in enumerate(text.splitlines(), start=1):
        line = line.strip()
        if not line:
            continue
        try:
            record = json.loads(line)
            category = str(record["category"])
            avg = float(record["AvgMetricValue"])
        except (ValueError, KeyError, TypeError) as exc:
            parse_errors += 1
            logging.error("WINDOW_PARSE_ERROR %s", json.dumps(
                {"blob": blob_name, "line": line_no, "error": str(exc)}))
            continue

        windows += 1
        window_end = record.get("window_end")
        telemetry = {
            "alert_id": f"{category}|{window_end}",
            "blob": blob_name,
            "line": line_no,
            "category": category,
            "window_start": record.get("window_start"),
            "window_end": window_end,
            "EventVolume": record.get("EventVolume"),
            "AvgMetricValue": round(avg, 4),
            "MaxLatencyMs": record.get("MaxLatencyMs"),
            "threshold": ALERT_THRESHOLD,
            "threshold_note": "coursework threshold, not operational policy",
        }
        if avg < ALERT_THRESHOLD:
            alerts += 1
            logging.warning("LOW_SATISFACTION_ALERT %s", json.dumps(telemetry))
        else:
            logging.info("WINDOW_OK %s", json.dumps(telemetry))

    logging.info("WINDOW_FILE_SUMMARY %s", json.dumps({
        "blob": blob_name, "windows": windows,
        "alerts": alerts, "parse_errors": parse_errors}))

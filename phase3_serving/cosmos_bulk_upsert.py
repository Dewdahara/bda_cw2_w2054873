
import os
import json
import time
import csv
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor

from dotenv import load_dotenv
from azure.cosmos import CosmosClient

BASE_DIR = Path(__file__).resolve().parent
OUTPUT_DIR = BASE_DIR / "outputs"

load_dotenv(BASE_DIR / ".env")

client = CosmosClient(
    os.environ["COSMOS_ENDPOINT"],
    credential=os.environ["COSMOS_KEY"]
)

database = client.get_database_client(
    os.environ["COSMOS_DATABASE"]
)

container = database.get_container_client(
    os.environ["COSMOS_CONTAINER"]
)

with open(OUTPUT_DIR / "cosmos_documents.json",
          encoding="utf-8") as f:
    documents = json.load(f)

print("=" * 65)
print("PHASE 3.1 - COSMOS DB BULK UPSERT")
print("=" * 65)

properties = container.read()
partition_key = properties["partitionKey"]["paths"]

print(f"Database: {database.id}")
print(f"Container: {container.id}")
print(f"Partition key: {partition_key}")
print(f"Documents prepared: {len(documents):,}")

assert partition_key == ["/product_id"]
assert 0 < len(documents) <= 1000
assert len({d["id"] for d in documents}) == len(documents)

def upsert_document(document):
    charges = []

    def capture_charge(headers, response):
        charge = headers.get("x-ms-request-charge")
        if charge is not None:
            charges.append(float(charge))

    try:
        container.upsert_item(
            body=document,
            response_hook=capture_charge
        )

        return {
            "id": document["id"],
            "product_id": document["product_id"],
            "status": "SUCCESS",
            "request_charge_ru": sum(charges) if charges else None,
            "error": ""
        }

    except Exception as exc:
        return {
            "id": document["id"],
            "product_id": document["product_id"],
            "status": "FAILED",
            "request_charge_ru": None,
            "error": type(exc).__name__
        }

start = time.perf_counter()
results = []

with ThreadPoolExecutor(max_workers=8) as executor:
    for i, result in enumerate(
        executor.map(upsert_document, documents), start=1
    ):
        results.append(result)

        if i % 100 == 0 or i == len(documents):
            print(f"Processed: {i:,}/{len(documents):,}")

elapsed = time.perf_counter() - start

successful = sum(r["status"] == "SUCCESS" for r in results)
failed = len(results) - successful

total_ru = sum(
    r["request_charge_ru"] or 0 for r in results
)

missing_ru = sum(
    r["status"] == "SUCCESS"
    and r["request_charge_ru"] is None
    for r in results
)

log_path = OUTPUT_DIR / "cosmos_bulk_upsert_log.csv"

with open(log_path, "w", newline="", encoding="utf-8") as f:
    writer = csv.DictWriter(
        f, fieldnames=list(results[0].keys())
    )
    writer.writeheader()
    writer.writerows(results)

stored_count = list(container.query_items(
    query="SELECT VALUE COUNT(1) FROM c",
    enable_cross_partition_query=True
))[0]

summary = {
    "documents_attempted": len(documents),
    "successful_upserts": successful,
    "failed_upserts": failed,
    "verified_container_count": stored_count,
    "reported_upsert_ru": round(total_ru, 4),
    "successful_upserts_missing_ru": missing_ru,
    "elapsed_seconds": round(elapsed, 2),
    "parallel_workers": 8
}

with open(OUTPUT_DIR / "cosmos_upsert_summary.json",
          "w", encoding="utf-8") as f:
    json.dump(summary, f, indent=4)

print("\n" + "=" * 65)
print("BULK UPSERT RESULTS")
print("=" * 65)
print(f"Attempted documents: {len(documents):,}")
print(f"Successful upserts: {successful:,}")
print(f"Failed upserts: {failed:,}")
print(f"Verified container count: {stored_count:,}")
print(f"Reported upsert RU: {total_ru:,.4f}")
print(f"Successful upserts missing RU: {missing_ru}")
print(f"Execution time: {elapsed:.2f} seconds")
print(f"Log saved: {log_path}")

if failed == 0 and stored_count == len(documents):
    print("\nBULK UPSERT COMPLETED SUCCESSFULLY")
else:
    print("\nWARNING: Verification required")
    raise SystemExit(1)

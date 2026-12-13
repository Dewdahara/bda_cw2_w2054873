
import os
import json
import csv
import time
from pathlib import Path

from dotenv import load_dotenv
from azure.cosmos import CosmosClient

BASE = Path(__file__).resolve().parent
load_dotenv(BASE / ".env")

client = CosmosClient(
    os.environ["COSMOS_ENDPOINT"],
    credential=os.environ["COSMOS_KEY"]
)

container = client.get_database_client(
    os.environ["COSMOS_DATABASE"]
).get_container_client(
    os.environ["COSMOS_CONTAINER"]
)

with open(BASE / "outputs" / "cosmos_documents.json") as f:
    documents = json.load(f)

product_id = documents[0]["product_id"]
document_id = documents[0]["id"]

results = []

def benchmark(name, operation):
    charges = []

    def capture(headers, response):
        if "x-ms-request-charge" in headers:
            charges.append(float(headers["x-ms-request-charge"]))

    start = time.perf_counter()
    rows = operation(capture)
    elapsed = (time.perf_counter() - start) * 1000

    if not charges:
        raise RuntimeError("No SDK request charge captured")

    result = {
        "operation": name,
        "request_units": round(sum(charges), 4),
        "returned_records": len(rows),
        "elapsed_ms": round(elapsed, 2)
    }

    results.append(result)

    print(f"\n{name}")
    print(f"Request charge: {result['request_units']} RU")
    print(f"Returned records: {len(rows)}")
    print(f"Execution time: {elapsed:.2f} ms")


print("=" * 60)
print("PHASE 3.1 - COSMOS DB RU BENCHMARK")
print("=" * 60)
print(f"Selected product ID: {product_id}")

benchmark(
    "Point read",
    lambda hook: [
        container.read_item(
            item=document_id,
            partition_key=product_id,
            response_hook=hook
        )
    ]
)

benchmark(
    "Projected single-partition query",
    lambda hook: list(container.query_items(
        query="""
        SELECT c.id, c.category, c.secondary_metric
        FROM c
        WHERE c.product_id = @pid
        """,
        parameters=[
            {"name": "@pid", "value": product_id}
        ],
        partition_key=product_id,
        response_hook=hook
    ))
)

benchmark(
    "Cross-partition query",
    lambda hook: list(container.query_items(
        query="""
        SELECT c.id, c.category, c.secondary_metric
        FROM c
        WHERE c.secondary_metric <= 2
        """,
        enable_cross_partition_query=True,
        response_hook=hook
    ))
)

output = BASE / "outputs" / "cosmos_ru_benchmark.csv"

with open(output, "w", newline="") as f:
    writer = csv.DictWriter(
        f, fieldnames=results[0].keys()
    )
    writer.writeheader()
    writer.writerows(results)

print("\n" + "=" * 60)
print("RU BENCHMARK COMPLETED SUCCESSFULLY")
print(f"Results saved to: {output}")

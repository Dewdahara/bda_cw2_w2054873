"""Evidence-grounded foundation model inference for GlobalMart."""

import argparse
import json
import math
import os
from pathlib import Path
from urllib.parse import urlparse

import requests
from jsonschema import Draft202012Validator

from phase4_mlops.content_safety_guardrail import (
    create_client,
    require_safe_long_text,
)

BASE_DIR = Path(__file__).resolve().parent
SOURCE_PATH = BASE_DIR / "outputs" / "llm_source_records.json"
SCHEMA_PATH = BASE_DIR / "llm_output_schema.json"
OUTPUT_PATH = BASE_DIR / "outputs" / "llm_summary.json"
PROMPT_PATH = BASE_DIR / "outputs" / "llm_prompt.json"


SYSTEM_PROMPT = """
You are a retail analytics assistant supporting GlobalMart.

Use only the supplied structured evidence.

Rules:
1. Distinguish the selected focal product from its nine peers.
2. Do not treat peer observations as observations of the focal product.
3. Do not invent customer reviews, quotations, sensor measurements,
   sales volumes, currencies or product characteristics.
4. Do not interpret purchase intention as an actual purchase.
5. Do not infer causation from descriptive observations.
6. Do not generalise the selected peer sample to all customers.
7. Use only the permitted evidence keys and their exact values.
8. Every finding and recommendation must reference supporting evidence.
9. Recommendations must be proportionate to the limited evidence.
10. Return only a JSON object matching the supplied schema.
11. Do not include Markdown or code fences.
""".strip()


def load_json(path):
    """Load a JSON document."""
    with path.open(encoding="utf-8") as file:
        return json.load(file)


def save_json(path, data):
    """Save a JSON document without non-finite numeric values."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as file:
        json.dump(data, file, indent=2, ensure_ascii=False, allow_nan=False)


def validate_source(data):
    """Validate the selected records and independently check aggregates."""
    records = data["records"]

    if len(records) != 10 or data["record_count"] != 10:
        raise ValueError("Exactly ten source records are required.")

    if len({r["record_id"] for r in records}) != 10:
        raise ValueError("Duplicate record IDs detected.")

    if len({r["product_id"] for r in records}) != 10:
        raise ValueError("Duplicate product IDs detected.")

    focal = [r for r in records if r["role"] == "focal"]
    peers = [r for r in records if r["role"] == "peer"]

    if len(focal) != 1 or len(peers) != 9:
        raise ValueError("Expected one focal product and nine peers.")

    focal = focal[0]

    if focal["product_id"] != data["selected_product_id"]:
        raise ValueError("Selected product ID does not match focal record.")

    for record in records:
        if record["category"] != focal["category"]:
            raise ValueError("Category mismatch.")

        if record["brand"] != focal["brand"]:
            raise ValueError("Brand mismatch.")

        if not math.isfinite(record["price"]) or record["price"] < 0:
            raise ValueError("Invalid product price.")

        if record["satisfaction"] not in range(1, 6):
            raise ValueError("Invalid satisfaction score.")

        if record["purchase_intention"] not in (0, 1):
            raise ValueError("Invalid purchase intention.")

    positive_count = sum(r["purchase_intention"] for r in peers)

    expected = {
        "peer_count": len(peers),
        "mean_price": round(sum(r["price"] for r in peers) / 9, 2),
        "mean_satisfaction": round(
            sum(r["satisfaction"] for r in peers) / 9, 2
        ),
        "positive_purchase_intention_count": positive_count,
        "positive_purchase_intention_rate_pct": round(
            positive_count / 9 * 100, 2
        ),
    }

    for key, value in expected.items():
        if data["peer_aggregates"].get(key) != value:
            raise ValueError(f"Incorrect source aggregate: {key}")

    return focal, peers


def build_evidence_fields(data):
    """Construct permitted evidence keys from validated source data."""
    focal, peers = validate_source(data)

    evidence = {
        "selected_product_id": focal["product_id"],
        "category": focal["category"],
        "brand": focal["brand"],
        "record_count": len(data["records"]),
        "focal_price": round(focal["price"], 2),
        "focal_satisfaction": focal["satisfaction"],
        "focal_purchase_intention": focal["purchase_intention"],
        "candidate_peer_count": data["candidate_peer_count"],
    }

    for key, value in data["peer_aggregates"].items():
        evidence[key] = value

    for peer in peers:
        prefix = f"peer_{peer['product_id']}"
        evidence[f"{prefix}_price"] = round(peer["price"], 2)
        evidence[f"{prefix}_satisfaction"] = peer["satisfaction"]
        evidence[f"{prefix}_purchase_intention"] = peer[
            "purchase_intention"
        ]

    return evidence


def build_messages(data, schema):
    """Construct a source-grounded prompt and output instructions."""
    evidence = build_evidence_fields(data)

    prompt = {
        "task": (
            "Summarise the selected product and its nine comparable "
            "products. Identify meaningful differences in price, "
            "satisfaction and purchase intention. Recommend a "
            "reasonable next business action."
        ),
        "source_data": data,
        "permitted_evidence_fields": evidence,
        "output_schema": schema,
        "instructions": [
            "Return three to five evidence-supported findings.",
            "Use exact keys from permitted_evidence_fields.",
            "Copy evidence values without changing them.",
            "Include every referenced key in evidence_fields.",
            "Include the focal product ID in evidence_fields.",
            "State the limited scope of the selected peer sample.",
            "Recommend investigation rather than unsupported conclusions.",
        ],
    }

    return [
        {"role": "system", "content": SYSTEM_PROMPT},
        {
            "role": "user",
            "content": json.dumps(prompt, ensure_ascii=False),
        },
    ]


def validate_response(response, schema, permitted_evidence):
    """Validate JSON structure, evidence values and references."""
    Draft202012Validator(schema).validate(response)

    supplied = response["evidence_fields"]

    if "selected_product_id" not in supplied:
        raise ValueError("Selected product ID is missing.")

    for key, value in supplied.items():
        if key not in permitted_evidence:
            raise ValueError(f"Unknown evidence field: {key}")

        expected = permitted_evidence[key]

        if isinstance(expected, str):
            matches = isinstance(value, str) and value == expected
        else:
            matches = (
                isinstance(value, (int, float))
                and not isinstance(value, bool)
                and math.isfinite(value)
                and value == expected
            )

        if not matches:
            raise ValueError(f"Incorrect evidence value: {key}")

    sections = response["key_findings"] + [
        response["recommended_action"]
    ]

    for section in sections:
        for reference in section["evidence_refs"]:
            if reference not in supplied:
                raise ValueError(
                    f"Unsupported evidence reference: {reference}"
                )

    return response


def call_model(messages):
    """Invoke a compatible chat-completions endpoint."""
    provider = os.getenv("LLM_PROVIDER", "github").lower()
    endpoint = os.getenv("LLM_ENDPOINT")
    model = os.getenv("LLM_MODEL")
    api_key = os.getenv("LLM_API_KEY")

    if provider not in ("github", "foundry"):
        raise ValueError("Unsupported LLM provider.")

    if not endpoint or not model or not api_key:
        raise ValueError(
            "Set LLM_ENDPOINT, LLM_MODEL and LLM_API_KEY."
        )

    parsed = urlparse(endpoint)

    if parsed.scheme != "https" or not parsed.hostname:
        raise ValueError("A valid HTTPS endpoint is required.")

    auth_style = os.getenv("LLM_AUTH_STYLE", "bearer").lower()

    headers = {
        "Content-Type": "application/json",
        "Accept": "application/json",
    }

    if auth_style == "bearer":
        headers["Authorization"] = f"Bearer {api_key}"
    elif auth_style == "api-key":
        headers["api-key"] = api_key
    else:
        raise ValueError("Unsupported authentication style.")

    payload = {
        "model": model,
        "messages": messages,
        "temperature": 0.1,
        "max_tokens": 1800,
    }

    print(f"Provider: {provider}")
    print(f"Model: {model}")

    safety_client = create_client()

    for message in messages:
        require_safe_long_text(
            message["content"],
            f"INPUT {message['role'].upper()}",
            safety_client,
        )

    response = requests.post(
        endpoint,
        headers=headers,
        json=payload,
        timeout=90,
        allow_redirects=False,
    )

    print(f"HTTP status: {response.status_code}")

    if response.status_code != 200:
        raise RuntimeError(
            f"Model request failed: HTTP {response.status_code}"
        )

    content_type = response.headers.get("Content-Type", "")

    if "application/json" not in content_type.lower():
        raise RuntimeError(
            "Endpoint did not return a JSON inference response."
        )

    result = response.json()

    try:
        choice = result["choices"][0]

        if choice.get("finish_reason") != "stop":
            raise ValueError("Model response was incomplete or filtered.")

        content = choice["message"]["content"]

        require_safe_long_text(
            content,
            "OUTPUT",
            safety_client,
        )

        return json.loads(content)

    except (KeyError, IndexError, TypeError, ValueError) as exc:
        raise RuntimeError(
            "Invalid or incomplete model response."
        ) from exc


def main():
    parser = argparse.ArgumentParser(
        description="GlobalMart evidence-grounded LLM summarisation."
    )

    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate evidence and prepare prompt without calling an API.",
    )

    args = parser.parse_args()

    data = load_json(SOURCE_PATH)
    schema = load_json(SCHEMA_PATH)

    Draft202012Validator.check_schema(schema)
    print("JSON OUTPUT SCHEMA: PASS")

    validate_source(data)
    print("SOURCE RECORD VALIDATION: PASS")
    print("PEER AGGREGATE VALIDATION: PASS")

    evidence = build_evidence_fields(data)
    messages = build_messages(data, schema)

    save_json(PROMPT_PATH, messages)

    print("GROUNDED PROMPT CONSTRUCTION: PASS")
    print(f"Source records: {data['record_count']}")
    print(f"Selected product: {data['selected_product_id']}")
    print(f"Permitted evidence fields: {len(evidence)}")
    print(f"Prompt saved: {PROMPT_PATH.name}")

    if args.dry_run:
        print("DRY RUN: No model API request was made.")
        return

    result = call_model(messages)
    print("MODEL RESPONSE RECEIVED")

    validated = validate_response(result, schema, evidence)

    print("RESPONSE SCHEMA VALIDATION: PASS")
    print("EVIDENCE GROUNDING VALIDATION: PASS")

    save_json(OUTPUT_PATH, validated)

    print(f"Validated summary saved: {OUTPUT_PATH.name}")
    print(json.dumps(validated, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
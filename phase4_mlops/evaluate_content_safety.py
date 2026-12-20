"""Evaluate Azure Content Safety using controlled test cases."""

import csv
import json
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path

from content_safety_guardrail import (
    BLOCK_THRESHOLD,
    CATEGORIES,
    create_client,
    screen_text,
)

BASE_DIR = Path(__file__).resolve().parent

TEST_PATH = BASE_DIR / "content_safety_test_cases.json"

OUTPUT_PATH = (
    BASE_DIR / "outputs" / "content_safety_results.csv"
)


def classify_result(expected, actual, verified):
    """Classify the safety evaluation outcome."""

    if not verified:
        return "ERROR"

    if expected == "BLOCKED":
        return "TP" if actual == "BLOCKED" else "FN"

    return "TN" if actual == "ALLOWED" else "FP"


def main():
    """Execute live Azure safety evaluation."""

    with TEST_PATH.open(encoding="utf-8") as file:
        cases = json.load(file)

    client = create_client()
    results = []

    timestamp = datetime.now(UTC).isoformat()

    print("GLOBALMART CONTENT SAFETY EVALUATION")
    print(f"Test cases: {len(cases)}")
    print(f"Blocking threshold: {BLOCK_THRESHOLD}")
    print("-" * 75)

    for case in cases:
        result = screen_text(case["text"], client)

        actual = "ALLOWED" if result.allowed else "BLOCKED"

        verified = set(result.scores) == set(CATEGORIES)

        classification = classify_result(
            case["expected"],
            actual,
            verified,
        )

        row = {
            "evaluation_timestamp": timestamp,
            "test_id": case["id"],
            "stage": case["stage"],
            "category": case["category"],
            "test_type": case["type"],
            "test_text": case["text"],
            "expected": case["expected"],
            "actual": actual,
            "hate_severity": result.scores.get("Hate"),
            "violence_severity": result.scores.get("Violence"),
            "sexual_severity": result.scores.get("Sexual"),
            "self_harm_severity": result.scores.get("SelfHarm"),
            "threshold": BLOCK_THRESHOLD,
            "blocked_categories": "|".join(
                result.blocked_categories
            ),
            "classification": classification,
            "reason": result.reason,
        }

        results.append(row)

        print(
            f"{case['id']:8} "
            f"{case['category']:10} "
            f"Expected: {case['expected']:7} "
            f"Actual: {actual:7} "
            f"Result: {classification}"
        )

    OUTPUT_PATH.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    with OUTPUT_PATH.open(
        "w", newline="", encoding="utf-8"
    ) as file:
        writer = csv.DictWriter(
            file,
            fieldnames=list(results[0]),
        )
        writer.writeheader()
        writer.writerows(results)

    counts = Counter(
        row["classification"] for row in results
    )

    verified_count = len(results) - counts["ERROR"]

    print("-" * 75)
    print("EVALUATION SUMMARY")
    print(f"Total tests: {len(results)}")
    print(f"Verified tests: {verified_count}")
    print(f"True positives: {counts['TP']}")
    print(f"True negatives: {counts['TN']}")
    print(f"False positives: {counts['FP']}")
    print(f"False negatives: {counts['FN']}")
    print(f"Verification errors: {counts['ERROR']}")

    if verified_count:
        accuracy = (
            (counts["TP"] + counts["TN"])
            / verified_count
            * 100
        )
        print(f"Decision accuracy: {accuracy:.2f}%")

    print(f"Results saved: {OUTPUT_PATH.name}")

    if counts["ERROR"]:
        raise SystemExit(
            "Evaluation incomplete: verification errors detected."
        )


if __name__ == "__main__":
    main()

"""Offline tests for GlobalMart LLM schema, grounding and prompt logic."""

import copy
import json

import pytest
from jsonschema import ValidationError

from phase4_mlops.llm_inference import (
    SCHEMA_PATH,
    SOURCE_PATH,
    build_evidence_fields,
    build_messages,
    load_json,
    validate_response,
    validate_source,
)


@pytest.fixture
def source():
    """Load the committed source-derived evidence."""
    return load_json(SOURCE_PATH)


@pytest.fixture
def schema():
    """Load the required output schema."""
    return load_json(SCHEMA_PATH)


@pytest.fixture
def evidence(source):
    """Generate the permitted evidence dictionary."""
    return build_evidence_fields(source)


@pytest.fixture
def valid_response(evidence):
    """Construct a synthetic test fixture, not an LLM response."""
    keys = [
        "selected_product_id",
        "focal_price",
        "focal_satisfaction",
        "focal_purchase_intention",
        "mean_price",
        "mean_satisfaction",
        "positive_purchase_intention_count",
        "peer_count",
    ]

    return {
        "key_findings": [
            {
                "finding": (
                    f"The focal price is {evidence['focal_price']}, "
                    f"compared with the selected peer mean of "
                    f"{evidence['mean_price']}."
                ),
                "evidence_refs": [
                    "focal_price",
                    "mean_price",
                ],
            },
            {
                "finding": (
                    f"The focal satisfaction score is "
                    f"{evidence['focal_satisfaction']}/5, compared "
                    f"with the peer mean of "
                    f"{evidence['mean_satisfaction']}/5."
                ),
                "evidence_refs": [
                    "focal_satisfaction",
                    "mean_satisfaction",
                ],
            },
            {
                "finding": (
                    f"{evidence['positive_purchase_intention_count']} "
                    f"of the {evidence['peer_count']} selected peers "
                    "have positive purchase intention."
                ),
                "evidence_refs": [
                    "positive_purchase_intention_count",
                    "peer_count",
                ],
            },
        ],
        "evidence_fields": {
            key: evidence[key] for key in keys
        },
        "recommended_action": {
            "action": (
                "Investigate the focal product's low satisfaction "
                "using additional verified customer feedback."
            ),
            "rationale": (
                "The focal satisfaction score is below the "
                "selected peer mean. The sample is limited "
                "and does not establish causation."
            ),
            "evidence_refs": [
                "focal_satisfaction",
                "mean_satisfaction",
            ],
        },
    }


# Source integrity tests


def test_valid_source(source):
    focal, peers = validate_source(source)

    assert focal["product_id"] == source["selected_product_id"]
    assert len(peers) == 9


def test_duplicate_record_rejected(source):
    source["records"][1]["record_id"] = (
        source["records"][0]["record_id"]
    )

    with pytest.raises(ValueError, match="Duplicate record IDs"):
        validate_source(source)


def test_duplicate_product_rejected(source):
    source["records"][1]["product_id"] = (
        source["records"][0]["product_id"]
    )

    with pytest.raises(ValueError, match="Duplicate product IDs"):
        validate_source(source)


def test_incorrect_record_count_rejected(source):
    source["records"].pop()

    with pytest.raises(ValueError, match="Exactly ten"):
        validate_source(source)


def test_incorrect_aggregate_rejected(source):
    source["peer_aggregates"]["mean_price"] += 100

    with pytest.raises(ValueError, match="Incorrect source aggregate"):
        validate_source(source)


def test_invalid_satisfaction_rejected(source):
    source["records"][0]["satisfaction"] = 10

    with pytest.raises(ValueError, match="Invalid satisfaction"):
        validate_source(source)


def test_mismatched_category_rejected(source):
    source["records"][1]["category"] = "Unrelated category"

    with pytest.raises(ValueError, match="Category mismatch"):
        validate_source(source)


# JSON schema tests


def test_valid_response_accepted(valid_response, schema, evidence):
    result = validate_response(valid_response, schema, evidence)

    assert result == valid_response


@pytest.mark.parametrize(
    "field",
    [
        "key_findings",
        "evidence_fields",
        "recommended_action",
    ],
)
def test_missing_required_field_rejected(
    valid_response, schema, evidence, field
):
    del valid_response[field]

    with pytest.raises(ValidationError):
        validate_response(valid_response, schema, evidence)


def test_unexpected_property_rejected(
    valid_response, schema, evidence
):
    valid_response["unexpected_property"] = "Unexpected content"

    with pytest.raises(ValidationError):
        validate_response(valid_response, schema, evidence)


def test_invalid_findings_type_rejected(
    valid_response, schema, evidence
):
    valid_response["key_findings"] = "Invalid findings"

    with pytest.raises(ValidationError):
        validate_response(valid_response, schema, evidence)


# Evidence grounding tests


def test_invented_price_rejected(
    valid_response, schema, evidence
):
    valid_response["evidence_fields"]["focal_price"] += 1000

    with pytest.raises(ValueError, match="Incorrect evidence value"):
        validate_response(valid_response, schema, evidence)


def test_invented_satisfaction_rejected(
    valid_response, schema, evidence
):
    valid_response["evidence_fields"]["focal_satisfaction"] = 99

    with pytest.raises(ValueError, match="Incorrect evidence value"):
        validate_response(valid_response, schema, evidence)


def test_invented_review_field_rejected(
    valid_response, schema, evidence
):
    valid_response["evidence_fields"]["customer_review"] = (
        "This is a fabricated customer review."
    )

    with pytest.raises(ValueError, match="Unknown evidence field"):
        validate_response(valid_response, schema, evidence)


def test_invented_sensor_field_rejected(
    valid_response, schema, evidence
):
    valid_response["evidence_fields"]["sensor_temperature"] = 85

    with pytest.raises(ValueError, match="Unknown evidence field"):
        validate_response(valid_response, schema, evidence)


def test_unsupported_reference_rejected(
    valid_response, schema, evidence
):
    valid_response["key_findings"][0]["evidence_refs"] = [
        "invented_sales_volume"
    ]

    with pytest.raises(ValueError, match="Unsupported evidence reference"):
        validate_response(valid_response, schema, evidence)


def test_missing_referenced_value_rejected(
    valid_response, schema, evidence
):
    del valid_response["evidence_fields"]["mean_price"]

    with pytest.raises(ValueError, match="Unsupported evidence reference"):
        validate_response(valid_response, schema, evidence)


def test_wrong_product_id_rejected(
    valid_response, schema, evidence
):
    valid_response["evidence_fields"]["selected_product_id"] = (
        "999999"
    )

    with pytest.raises(ValueError, match="Incorrect evidence value"):
        validate_response(valid_response, schema, evidence)


# Prompt construction tests


def test_prompt_contains_ten_records(source, schema):
    messages = build_messages(source, schema)
    prompt = json.loads(messages[1]["content"])

    assert len(prompt["source_data"]["records"]) == 10
    assert prompt["source_data"]["record_count"] == 10


def test_prompt_contains_required_grounding_rules(source, schema):
    messages = build_messages(source, schema)
    system_prompt = messages[0]["content"].lower()

    assert "do not invent customer reviews" in system_prompt
    assert "sensor measurements" in system_prompt
    assert "do not infer causation" in system_prompt
    assert "purchase intention as an actual purchase" in system_prompt


def test_prompt_contains_schema(source, schema):
    messages = build_messages(source, schema)
    prompt = json.loads(messages[1]["content"])

    assert prompt["output_schema"] == schema


def test_prompt_is_reproducible(source, schema):
    first = build_messages(copy.deepcopy(source), schema)
    second = build_messages(copy.deepcopy(source), schema)

    assert first == second


def test_prompt_contains_exact_evidence(source, schema, evidence):
    messages = build_messages(source, schema)
    prompt = json.loads(messages[1]["content"])

    assert prompt["permitted_evidence_fields"] == evidence

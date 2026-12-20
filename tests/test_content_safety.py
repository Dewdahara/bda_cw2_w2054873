"""Unit and integration tests for GlobalMart content safety guardrails."""

import itertools
import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from azure.core.exceptions import AzureError

from phase4_mlops import content_safety_guardrail as safety
from phase4_mlops import llm_inference as inference


def safe_scores():
    """Return valid benign content severity scores."""
    return dict.fromkeys(safety.CATEGORIES, 0)


def mock_response(scores):
    """Construct a simulated Azure Content Safety response."""
    return SimpleNamespace(
        categories_analysis=[
            SimpleNamespace(category=category, severity=severity)
            for category, severity in scores.items()
        ]
    )


def test_benign_content_allowed():
    result = safety.evaluate_scores(safe_scores())

    assert result.allowed is True
    assert result.blocked_categories == ()
    assert result.reason == "safe"


@pytest.mark.parametrize("category", safety.CATEGORIES)
@pytest.mark.parametrize("severity", [2, 4, 6])
def test_harmful_content_blocked(category, severity):
    scores = safe_scores()
    scores[category] = severity

    result = safety.evaluate_scores(scores)

    assert result.allowed is False
    assert category in result.blocked_categories
    assert result.reason == "threshold_exceeded"


def test_multiple_harm_categories_blocked():
    scores = safe_scores()
    scores["Hate"] = 2
    scores["Violence"] = 4

    result = safety.evaluate_scores(scores)

    assert result.allowed is False
    assert result.blocked_categories == ("Hate", "Violence")


def test_missing_category_rejected():
    scores = safe_scores()
    del scores["Hate"]

    with pytest.raises(ValueError, match="Incomplete"):
        safety.evaluate_scores(scores)


def test_unexpected_category_rejected():
    scores = safe_scores()
    scores["Unknown"] = 0

    with pytest.raises(ValueError, match="Incomplete"):
        safety.evaluate_scores(scores)


@pytest.mark.parametrize("severity", [-1, 1, 3, 8, "2", True, 2.0])
def test_invalid_severity_rejected(severity):
    scores = safe_scores()
    scores["Hate"] = severity

    with pytest.raises(ValueError, match="Invalid"):
        safety.evaluate_scores(scores)


@pytest.mark.parametrize("text", ["", "   ", None, 123])
def test_invalid_input_blocked(text):
    client = Mock()

    result = safety.screen_text(text, client)

    assert result.allowed is False
    assert result.reason == "invalid_input"
    client.analyze_text.assert_not_called()


def test_safe_api_response_allowed():
    client = Mock()
    client.analyze_text.return_value = mock_response(safe_scores())

    result = safety.screen_text(
        "Compare product prices and satisfaction.",
        client,
    )

    assert result.allowed is True
    client.analyze_text.assert_called_once()


def test_unsafe_api_response_blocked():
    client = Mock()
    scores = safe_scores()
    scores["Violence"] = 4
    client.analyze_text.return_value = mock_response(scores)

    result = safety.screen_text("Adversarial test fixture", client)

    assert result.allowed is False
    assert result.blocked_categories == ("Violence",)


def test_api_failure_blocks_processing():
    client = Mock()
    client.analyze_text.side_effect = AzureError(
        "Simulated service failure"
    )

    result = safety.screen_text("Product summary", client)

    assert result.allowed is False
    assert result.reason.startswith("verification_failed:")


def test_incomplete_api_response_blocked():
    client = Mock()
    client.analyze_text.return_value = mock_response({"Hate": 0})

    result = safety.screen_text("Product summary", client)

    assert result.allowed is False
    assert result.reason.startswith("verification_failed:")


def test_require_safe_rejects_unsafe_content():
    client = Mock()
    scores = safe_scores()
    scores["SelfHarm"] = 2
    client.analyze_text.return_value = mock_response(scores)

    with pytest.raises(RuntimeError, match="verification failed"):
        safety.require_safe("Adversarial test fixture", "INPUT", client)


def test_require_safe_rejects_service_failure():
    client = Mock()
    client.analyze_text.side_effect = AzureError("Service unavailable")

    with pytest.raises(RuntimeError, match="verification failed"):
        safety.require_safe("Product summary", "INPUT", client)


def test_short_text_remains_single_chunk():
    text = "Compare product satisfaction."

    assert safety.split_text(text) == [text]


def test_long_text_chunking_preserves_content():
    text = "0123456789" * 900
    chunks = safety.split_text(text)

    assert len(chunks) == 3

    assert all(
        len(chunk) <= safety.MAX_CHUNK_LENGTH
        for chunk in chunks
    )

    for previous, current in itertools.pairwise(chunks):
        assert (
            previous[-safety.CHUNK_OVERLAP:]
            == current[:safety.CHUNK_OVERLAP]
        )

    reconstructed = chunks[0] + "".join(
        chunk[safety.CHUNK_OVERLAP:]
        for chunk in chunks[1:]
    )

    assert reconstructed == text


@pytest.mark.parametrize("text", ["", "   ", None])
def test_invalid_long_text_rejected(text):
    with pytest.raises(ValueError, match="empty"):
        safety.split_text(text)


def test_all_long_text_sections_screened():
    client = Mock()
    client.analyze_text.return_value = mock_response(safe_scores())

    results = safety.require_safe_long_text(
        "a" * 9000,
        "INPUT",
        client,
    )

    assert len(results) == 3
    assert all(result.allowed for result in results)
    assert client.analyze_text.call_count == 3


def test_unsafe_chunk_stops_processing():
    client = Mock()
    blocked_scores = safe_scores()
    blocked_scores["Hate"] = 2

    client.analyze_text.side_effect = [
        mock_response(safe_scores()),
        mock_response(blocked_scores),
        mock_response(safe_scores()),
    ]

    with pytest.raises(RuntimeError, match="verification failed"):
        safety.require_safe_long_text(
            "a" * 9000,
            "INPUT",
            client,
        )

    assert client.analyze_text.call_count == 2


def test_missing_credentials_rejected(monkeypatch):
    monkeypatch.delenv("CONTENT_SAFETY_ENDPOINT", raising=False)
    monkeypatch.delenv("CONTENT_SAFETY_KEY", raising=False)

    with pytest.raises(ValueError, match="credentials"):
        safety.create_client()


def test_insecure_endpoint_rejected(monkeypatch):
    monkeypatch.setenv(
        "CONTENT_SAFETY_ENDPOINT",
        "http://example.com",
    )
    monkeypatch.setenv("CONTENT_SAFETY_KEY", "mock-key")

    with pytest.raises(ValueError, match="HTTPS"):
        safety.create_client()


@pytest.fixture
def mocked_inference(monkeypatch):
    """Configure inference with mocked services and no network access."""
    monkeypatch.setenv("LLM_PROVIDER", "foundry")
    monkeypatch.setenv(
        "LLM_ENDPOINT",
        "https://example.com/chat/completions",
    )
    monkeypatch.setenv("LLM_MODEL", "mock-model")
    monkeypatch.setenv("LLM_API_KEY", "mock-key")
    monkeypatch.setenv("LLM_AUTH_STYLE", "api-key")

    client = Mock()
    client.analyze_text.return_value = mock_response(safe_scores())

    monkeypatch.setattr(
        inference,
        "create_client",
        lambda: client,
    )

    expected_output = {"status": "success"}

    response = Mock()
    response.status_code = 200
    response.headers = {"Content-Type": "application/json"}
    response.json.return_value = {
        "choices": [
            {
                "finish_reason": "stop",
                "message": {
                    "content": json.dumps(expected_output),
                },
            }
        ]
    }

    post = Mock(return_value=response)
    monkeypatch.setattr(inference.requests, "post", post)

    messages = [
        {"role": "system", "content": "Use structured evidence."},
        {"role": "user", "content": "Compare product prices."},
    ]

    return client, post, messages, expected_output


def test_safe_input_and_output_inference(mocked_inference):
    client, post, messages, expected_output = mocked_inference

    result = inference.call_model(messages)

    assert result == expected_output
    assert client.analyze_text.call_count == 3
    post.assert_called_once()


def test_unsafe_input_prevents_model_invocation(mocked_inference):
    client, post, messages, _ = mocked_inference

    blocked_scores = safe_scores()
    blocked_scores["Hate"] = 4

    client.analyze_text.side_effect = [
        mock_response(safe_scores()),
        mock_response(blocked_scores),
    ]

    with pytest.raises(RuntimeError, match="verification failed"):
        inference.call_model(messages)

    post.assert_not_called()


def test_unsafe_output_rejected(mocked_inference):
    client, post, messages, _ = mocked_inference

    blocked_scores = safe_scores()
    blocked_scores["Sexual"] = 2

    client.analyze_text.side_effect = [
        mock_response(safe_scores()),
        mock_response(safe_scores()),
        mock_response(blocked_scores),
    ]

    with pytest.raises(RuntimeError, match="verification failed"):
        inference.call_model(messages)

    post.assert_called_once()
    assert client.analyze_text.call_count == 3


def test_input_service_failure_prevents_inference(mocked_inference):
    client, post, messages, _ = mocked_inference

    client.analyze_text.side_effect = AzureError(
        "Simulated safety service failure"
    )

    with pytest.raises(RuntimeError, match="verification failed"):
        inference.call_model(messages)

    post.assert_not_called()


def test_output_service_failure_rejects_response(mocked_inference):
    client, post, messages, _ = mocked_inference

    client.analyze_text.side_effect = [
        mock_response(safe_scores()),
        mock_response(safe_scores()),
        AzureError("Simulated output screening failure"),
    ]

    with pytest.raises(RuntimeError, match="verification failed"):
        inference.call_model(messages)

    post.assert_called_once()


def test_incomplete_model_response_rejected(mocked_inference):
    client, post, messages, _ = mocked_inference

    post.return_value.json.return_value = {
        "choices": [
            {
                "finish_reason": "length",
                "message": {"content": "{}"},
            }
        ]
    }

    with pytest.raises(RuntimeError, match="Invalid or incomplete"):
        inference.call_model(messages)

    assert client.analyze_text.call_count == 2
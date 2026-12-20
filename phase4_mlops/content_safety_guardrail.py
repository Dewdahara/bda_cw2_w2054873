"""Input and output content safety guardrails for GlobalMart."""

import os
from dataclasses import dataclass
from urllib.parse import urlparse

from azure.ai.contentsafety import ContentSafetyClient
from azure.ai.contentsafety.models import AnalyzeTextOptions
from azure.core.credentials import AzureKeyCredential
from azure.core.exceptions import AzureError

CATEGORIES = ("Hate", "Violence", "Sexual", "SelfHarm")
BLOCK_THRESHOLD = 2
VALID_SEVERITIES = (0, 2, 4, 6)
MAX_CHUNK_LENGTH = 4000
CHUNK_OVERLAP = 400


@dataclass(frozen=True)
class SafetyResult:
    """Record a content safety decision."""

    allowed: bool
    scores: dict
    blocked_categories: tuple
    reason: str


def evaluate_scores(scores):
    """Apply the GlobalMart content safety policy."""

    if set(scores) != set(CATEGORIES):
        raise ValueError("Incomplete safety category results.")

    for score in scores.values():
        if type(score) is not int or score not in VALID_SEVERITIES:
            raise ValueError("Invalid content safety severity.")

    blocked = tuple(
        category
        for category in CATEGORIES
        if scores[category] >= BLOCK_THRESHOLD
    )

    return SafetyResult(
        allowed=not blocked,
        scores=dict(scores),
        blocked_categories=blocked,
        reason="threshold_exceeded" if blocked else "safe",
    )


def create_client():
    """Create an authenticated Azure Content Safety client."""

    endpoint = os.getenv("CONTENT_SAFETY_ENDPOINT")
    key = os.getenv("CONTENT_SAFETY_KEY")

    if not endpoint or not key:
        raise ValueError("Content Safety credentials are missing.")

    parsed = urlparse(endpoint)

    if parsed.scheme != "https" or not parsed.hostname:
        raise ValueError("A valid HTTPS endpoint is required.")

    return ContentSafetyClient(
        endpoint,
        AzureKeyCredential(key),
    )


def screen_text(text, client=None):
    """Screen text and block processing if verification fails."""

    if not isinstance(text, str) or not text.strip():
        return SafetyResult(
            False, {}, (), "invalid_input"
        )

    try:
        if client is None:
            client = create_client()

        response = client.analyze_text(
            AnalyzeTextOptions(
                text=text,
                categories=list(CATEGORIES),
                output_type="FourSeverityLevels",
            )
        )

        scores = {
            item.category: item.severity
            for item in response.categories_analysis
        }

        return evaluate_scores(scores)

    except (AzureError, ValueError, TypeError, AttributeError) as exc:
        return SafetyResult(
            allowed=False,
            scores={},
            blocked_categories=(),
            reason=f"verification_failed:{type(exc).__name__}",
        )


def require_safe(text, stage, client=None):
    """Prevent unsafe or unverified content from proceeding."""

    result = screen_text(text, client)

    decision = "ALLOWED" if result.allowed else "BLOCKED"

    print(f"{stage} CONTENT SAFETY: {decision}")
    print(f"Severity scores: {result.scores}")
    print(f"Decision reason: {result.reason}")

    if not result.allowed:
        raise RuntimeError(
            f"{stage} content safety verification failed."
        )

    return result


def split_text(text):
    """Split long text into overlapping safety-check sections."""

    if not isinstance(text, str) or not text.strip():
        raise ValueError("Text must not be empty.")

    chunks = []
    start = 0

    while start < len(text):
        end = min(start + MAX_CHUNK_LENGTH, len(text))
        chunks.append(text[start:end])

        if end == len(text):
            break

        start = end - CHUNK_OVERLAP

    return chunks


def require_safe_long_text(text, stage, client=None):
    """Screen every section before allowing content to proceed."""

    chunks = split_text(text)

    if client is None:
        client = create_client()

    print(f"{stage} safety sections: {len(chunks)}")

    results = []

    for index, chunk in enumerate(chunks, start=1):
        result = require_safe(
            chunk,
            f"{stage} SECTION {index}/{len(chunks)}",
            client,
        )

        results.append(result)

    print(f"{stage} OVERALL CONTENT SAFETY: ALLOWED")

    return results
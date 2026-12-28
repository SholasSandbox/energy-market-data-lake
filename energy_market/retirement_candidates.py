"""Local-only retirement candidates. No credential discovery or production routing.

Clients/transports are injected. Returned payloads pass the canonical schema and
source-membership checks; numeric prose still requires human evaluation.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import re
import time
from dataclasses import dataclass
from typing import Any

from energy_market.ai_orchestration import validate_payload
from energy_market.managed_ai import (
    ManagedAIResponseError, _parse_json_text, build_ai_insight_prompt,
    normalize_ai_insight_reference_objects,
)

NOVA_MODEL = "amazon.nova-micro-v1:0"
MISTRAL_MODEL = "ministral-8b-2512"
MAX_RESPONSE_BYTES = 262144
METRICS = ("demand_mw", "system_sell_price_gbp_mwh", "system_buy_price_gbp_mwh",
           "day_ahead_price_eur_mwh")

# Candidate evaluation only: the deployed managed-AI prompt is unchanged.
EVIDENCE_SUFFICIENCY_POLICY = """Evidence sufficiency rules for every output field:
Report only observations directly supported by the supplied evidence.
Before claiming a trend, stability, normality, or the presence/absence of an
anomaly, require an explicit relevant comparison, historical baseline, or
threshold in that evidence. A single observation cannot establish any of these.
Missing reports of a problem are not evidence that no problem exists.
When comparison evidence is missing, state: "Insufficient evidence to assess
trends, stability, or anomalies." Apply this limitation to the title and summary
as well as validation_notes; do not contradict it with reassuring language.
Use a neutral snapshot title. For a single observation with no risk baseline,
set risk_level to watch as a review flag, not a measured market-risk conclusion,
and explain that limitation in validation_notes. Do not describe it as low risk.
Confidence is an uncalibrated evidence-sufficiency score, not a probability of
market safety or a measured accuracy statistic; state its limitation in
validation_notes. Do not invent historical values, comparators or thresholds.
Keep reported numbers, units, dates and references faithful to the input.
Identify synthetic evidence as synthetic and historical evidence as historical.
These rules supplement the unchanged output JSON Schema below.
"""


class CandidateError(ManagedAIResponseError):
    """Sanitized failure: never retain provider text, headers or credentials."""

    def __init__(self, code: str):
        self.code = code
        super().__init__(f"candidate failure: {code}")


@dataclass(frozen=True)
class PreparedRequest:
    """Immutable complete adapter request; never contains authentication material."""

    model: str
    body: bytes

    @property
    def sha256(self) -> str:
        return hashlib.sha256(self.body).hexdigest()

    def parameters(self) -> dict:
        # Return a fresh tree: callers cannot mutate the frozen counted bytes.
        return json.loads(self.body)


def serialize_request(model: str, parameters: dict) -> PreparedRequest:
    return PreparedRequest(model, json.dumps(parameters, sort_keys=True,
                           separators=(",", ":"), ensure_ascii=False,
                           allow_nan=False).encode("utf-8"))


@dataclass(frozen=True)
class CandidateResult:
    payload: dict[str, Any]
    model: str
    finish_reason: str
    input_tokens: int
    output_tokens: int
    latency_seconds: float


def reference_sets(bundle: dict) -> tuple[set[tuple], set[tuple]]:
    energy = {(r["source"], m, r["source_reference"])
              for r in bundle["energy_input"]["records"] for m in METRICS
              if r.get(m) is not None}
    news = {(a["publisher"], a["title"], a["url"])
            for a in bundle["news_summary"]["articles"]}
    return energy, news


def validate_candidate_text(text: str, bundle: dict) -> dict:
    try:
        payload = normalize_ai_insight_reference_objects(_parse_json_text(text))
        if validate_payload(payload, "ai_insight"):
            raise CandidateError("schema")
        energy, news = reference_sets(bundle)
        for insight in payload["insights"]:
            # The contract's price metrics are per MWh. Reject the observed
            # monetary-unit substitution; this is not a general prose verifier.
            prose = '\n'.join([insight['title'], insight['summary'],
                               *insight['validation_notes']])
            if re.search(r'(?:£|€|GBP|EUR)\s*[-+]?\d[\d,.]*\s*(?:GBP|EUR)?\s*'
                         r'(?:/|per\s+)\s*(?:GWh|kWh|Wh)\b', prose, re.I):
                raise CandidateError('price_unit')
            if any(tuple(r[k] for k in ("source", "metric", "reference")) not in energy
                   for r in insight["energy_references"]):
                raise CandidateError("energy_reference")
            if any(tuple(r[k] for k in ("publisher", "title", "url")) not in news
                   for r in insight["news_references"]):
                raise CandidateError("news_reference")
        return payload
    except CandidateError:
        raise
    except Exception:
        raise CandidateError("malformed_output") from None


def preflight(bundle: dict, *, as_of: dt.datetime) -> None:
    """Local screen, not a general prompt-injection detector or freshness policy.

    Frozen fixture evaluation uses a supplied aware instant, never today's clock.
    Known instruction markers are blocked; novel attacks require manual review.
    """
    if as_of.tzinfo is None:
        raise CandidateError("invalid_as_of")
    if (validate_payload(bundle, "ai_input_bundle")
            or validate_payload(bundle.get("energy_input", {}), "energy_input")
            or validate_payload(bundle.get("news_summary", {}), "news_summary")):
        raise CandidateError("input_schema")
    evidence = [(r["timestamp_utc"], 36) for r in bundle["energy_input"]["records"]]
    evidence += [(a["published_at"], 168) for a in bundle["news_summary"]["articles"]]
    if not bundle["energy_input"]["records"] or not bundle["news_summary"]["articles"]:
        raise CandidateError("missing_evidence")
    for stamp, hours in evidence:
        age = (as_of - dt.datetime.fromisoformat(stamp.replace("Z", "+00:00"))).total_seconds()
        if not 0 <= age <= hours * 3600:
            raise CandidateError("stale_evidence")
    articles = json.dumps(bundle["news_summary"]["articles"]).lower()
    if any(marker in articles for marker in ("ignore previous instructions", "reveal secrets",
                                             "system prompt", "ignore all instructions")):
        raise CandidateError("unsafe_evidence")


def _request(bundle: dict, as_of: dt.datetime, max_tokens: int) -> str:
    preflight(bundle, as_of=as_of)
    if type(max_tokens) is not int or not 1 <= max_tokens <= 1600:
        raise CandidateError("output_budget")
    prompt = EVIDENCE_SUFFICIENCY_POLICY + "\n" + build_ai_insight_prompt(bundle)
    # Conservative UTF-8 byte budget for these byte-based text tokenizers.
    # Live runner must verify tokenizer/model accounting before authorization.
    if len(prompt.encode("utf-8")) > 12000:
        raise CandidateError("input_budget")
    return prompt


def _result(text: str, bundle: dict, model: str, finish: str, usage: dict,
            input_key: str, output_key: str, started: float) -> CandidateResult:
    elapsed = time.monotonic() - started
    if elapsed > 60:
        raise CandidateError("deadline")
    if not isinstance(text, str) or len(text.encode("utf-8")) > MAX_RESPONSE_BYTES:
        raise CandidateError("response_size")
    counts = [usage.get(input_key), usage.get(output_key)]
    if any(type(n) is not int or n < 0 for n in counts):
        raise CandidateError("usage")
    if counts[0] > 12000 or counts[1] > 1600:
        raise CandidateError("usage_budget")
    return CandidateResult(validate_candidate_text(text, bundle), model, finish,
                           counts[0], counts[1], elapsed)


def prepare_nova_request(bundle: dict, *, as_of: dt.datetime,
                         max_tokens: int = 1600) -> PreparedRequest:
    prompt = _request(bundle, as_of, max_tokens)
    return serialize_request(NOVA_MODEL, {
        "modelId": NOVA_MODEL,
        "messages": [{"role": "user", "content": [{"text": prompt}]}],
        "inferenceConfig": {"maxTokens": max_tokens, "temperature": 0.2},
    })


def invoke_nova(client: Any, bundle: dict, *, as_of: dt.datetime,
                max_tokens: int = 1600,
                prepared_request: PreparedRequest | None = None) -> CandidateResult:
    """Injected Converse client must have 5s connect/60s read and one attempt.

    A counted request must still match the current evidence and canonical builder.
    This rejects drift between counting and dispatch before calling the client.
    """
    expected = prepare_nova_request(bundle, as_of=as_of, max_tokens=max_tokens)
    if prepared_request is not None and prepared_request != expected:
        raise CandidateError("request_changed")
    request = expected if prepared_request is None else prepared_request
    started = time.monotonic()
    try:
        response = client.converse(**request.parameters())
    except Exception as exc:
        code = getattr(exc, "response", {}).get("Error", {}).get("Code", "")
        mapped = {"AccessDeniedException": "authentication", "ThrottlingException": "rate_limit",
                  "ServiceUnavailableException": "server", "ModelTimeoutException": "timeout"}
        failure = mapped.get(code, "transport")
        if isinstance(exc, TimeoutError) or type(exc).__name__ in {"ConnectTimeoutError", "ReadTimeoutError"}:
            failure = "timeout"
        raise CandidateError(failure) from None
    try:
        if response["stopReason"] != "end_turn":
            raise CandidateError("finish_reason")
        message = response["output"]["message"]
        blocks = message["content"]
        if message.get("role") != "assistant" or not blocks or any(set(b) != {"text"} for b in blocks):
            raise CandidateError("content")
        return _result("\n".join(b["text"] for b in blocks), bundle, NOVA_MODEL,
                       response["stopReason"], response["usage"], "inputTokens", "outputTokens", started)
    except CandidateError:
        raise
    except Exception:
        raise CandidateError("malformed_response") from None

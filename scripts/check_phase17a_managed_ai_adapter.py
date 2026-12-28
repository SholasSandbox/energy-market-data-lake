#!/usr/bin/env python3
"""Self-check the Phase 17 managed AI adapter with fake clients only."""

from __future__ import annotations

import copy
import datetime as dt
import importlib.util
import io
import json
import os
import sys
from pathlib import Path
from typing import Any
from unittest.mock import patch

from botocore.exceptions import ReadTimeoutError


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from energy_market.ai_orchestration import (  # noqa: E402
    artifact_key,
    failed_payload_key,
    generate_run_id,
    raise_for_validation_errors,
    write_s3_json,
)
from energy_market.managed_ai import (  # noqa: E402
    DEFAULT_MAX_TOKENS,
    ManagedAIResponseError,
    build_bedrock_request,
    build_mistral_request,
    normalize_ai_insight_reference_objects,
    parse_bedrock_response,
    provider_from_model_id,
)
from energy_market.news_ai import build_ai_insight  # noqa: E402


class MemoryS3:
    """Tiny subset of the S3 client API used by the handlers."""

    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}

    def put_object(self, *, Bucket: str, Key: str, Body: bytes, **_: object) -> None:
        self.objects[(Bucket, Key)] = Body

    def get_object(self, *, Bucket: str, Key: str) -> dict[str, Any]:
        try:
            body = self.objects[(Bucket, Key)]
        except KeyError as exc:
            raise AssertionError(f"missing s3://{Bucket}/{Key}") from exc
        return {"Body": io.BytesIO(body)}


class FakeBedrock:
    """Fake Bedrock Runtime client for local proof."""

    def __init__(
        self,
        payload: dict[str, Any],
        *,
        expected_max_tokens: int = DEFAULT_MAX_TOKENS,
        expected_temperature: float = 0.2,
        expected_provider: str = "anthropic",
        response_shape: str = "anthropic",
    ) -> None:
        self.payload = payload
        self.expected_max_tokens = expected_max_tokens
        self.expected_temperature = expected_temperature
        self.expected_provider = expected_provider
        self.response_shape = response_shape
        self.calls: list[dict[str, Any]] = []

    def invoke_model(self, **kwargs: Any) -> dict[str, Any]:
        self.calls.append(kwargs)
        request = json.loads(kwargs["body"].decode("utf-8"))
        if request["max_tokens"] != self.expected_max_tokens:
            raise AssertionError("max token limit was not passed to Bedrock request")
        if request["temperature"] != self.expected_temperature:
            raise AssertionError("temperature was not passed to Bedrock request")
        if self.expected_provider == "mistral":
            if "anthropic_version" in request:
                raise AssertionError("Mistral request used Anthropic format")
            if not isinstance(request["messages"][0]["content"], str):
                raise AssertionError("Mistral message content must be a string")
        else:
            if request.get("anthropic_version") != "bedrock-2023-05-31":
                raise AssertionError("Anthropic request version was missing")
            content = request["messages"][0]["content"]
            if not isinstance(content, list) or content[0].get("type") != "text":
                raise AssertionError("Anthropic message content must be text blocks")
        text = json.dumps(self.payload)
        if self.response_shape == "mistral":
            body = {"choices": [{"message": {"role": "assistant", "content": text}}]}
        else:
            body = {"content": [{"type": "text", "text": text}]}
        return {
            "body": io.BytesIO(
                json.dumps(body).encode("utf-8"),
            ),
        }


class TimeoutBedrock:
    """Fake Bedrock client that proves the SDK-timeout failure path."""

    def invoke_model(self, **_: Any) -> dict[str, Any]:
        raise ReadTimeoutError(endpoint_url="https://bedrock-runtime.test")


def load_json(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as file:
        return json.load(file)


def load_handler_module():
    path = ROOT / "lambda" / "news_ai_orchestration.py"
    spec = importlib.util.spec_from_file_location("news_ai_orchestration", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"unable to load {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def main() -> int:
    bundle = load_json(ROOT / "docs" / "evidence" / "ai" / "ai_input_bundle_v1.sample.json")
    managed_payload = build_ai_insight(bundle)
    managed_payload["insights"][0]["validation_notes"] = [
        "Managed Bedrock adapter fake-client output.",
        "No live model invocation was made in Phase 17A.",
    ]
    raise_for_validation_errors(managed_payload, "ai_insight", "phase17a_fake_payload")

    # Reproduce the 2026-10-12 alert: normalization must not invent a metric.
    missing_metric = copy.deepcopy(managed_payload)
    del missing_metric["insights"][0]["energy_references"][0]["metric"]
    try:
        raise_for_validation_errors(
            normalize_ai_insight_reference_objects(missing_metric),
            "ai_insight",
            "merge_ai_insight_managed",
        )
    except ValueError as exc:
        if "insights.0.energy_references.0: 'metric' is a required property" not in str(exc):
            raise AssertionError("missing metric failed for an unexpected reason") from exc
    else:
        raise AssertionError("missing metric was silently accepted")

    managed_payload_with_reference_drift = copy.deepcopy(managed_payload)
    energy_reference = managed_payload_with_reference_drift["insights"][0][
        "energy_references"
    ][0]
    expected_energy_reference = energy_reference.pop("reference")
    energy_reference["value"] = "25118 MW"
    energy_reference["timestamp"] = "2026-08-08T07:30:10Z"
    news_reference = managed_payload_with_reference_drift["insights"][0][
        "news_references"
    ][0]
    news_reference["date"] = "2026-08-08"
    normalized_payload = normalize_ai_insight_reference_objects(
        managed_payload_with_reference_drift,
        bundle=bundle,
    )
    if (
        "value" not in energy_reference
        or "reference" in energy_reference
        or "date" not in news_reference
    ):
        raise AssertionError("reference normalization mutated the raw model payload")
    if set(normalized_payload["insights"][0]["energy_references"][0]) != {
        "source",
        "metric",
        "reference",
    }:
        raise AssertionError("energy reference normalization drifted")
    if (
        normalized_payload["insights"][0]["energy_references"][0]["reference"]
        != expected_energy_reference
    ):
        raise AssertionError("trusted energy reference was not restored")
    if set(normalized_payload["insights"][0]["news_references"][0]) != {
        "publisher",
        "title",
        "url",
    }:
        raise AssertionError("news reference normalization drifted")
    raise_for_validation_errors(
        normalized_payload,
        "ai_insight",
        "phase17_reference_normalization",
    )
    invalid_outside_reference = copy.deepcopy(managed_payload_with_reference_drift)
    invalid_outside_reference["insights"][0]["unexpected"] = "must remain invalid"
    try:
        raise_for_validation_errors(
            normalize_ai_insight_reference_objects(
                invalid_outside_reference,
                bundle=bundle,
            ),
            "ai_insight",
            "phase17_reference_normalization_boundary",
        )
    except ValueError as exc:
        errors = "\n".join(getattr(exc, "errors", [str(exc)]))
        if "'unexpected' was unexpected" not in errors:
            raise AssertionError("non-reference schema failure changed") from exc
    else:
        raise AssertionError("reference normalization hid an unrelated schema failure")

    request = build_bedrock_request(bundle, max_tokens=700, temperature=0.1)
    prompt = request["messages"][0]["content"][0]["text"]
    schema = load_json(ROOT / "schemas" / "ai_insight_v1.schema.json")
    if json.dumps(schema, separators=(",", ":"), sort_keys=True) not in prompt:
        raise AssertionError("model prompt does not include the actual output contract")
    if "never omit metric or invent it" not in prompt:
        raise AssertionError("model prompt does not constrain metric provenance")
    record = bundle["energy_input"]["records"][0]
    expected_reference = {
        "source": record["source"],
        "metric": "system_buy_price_gbp_mwh",
        "reference": record["source_reference"],
    }
    if json.dumps(expected_reference, separators=(",", ":"), sort_keys=True) not in prompt:
        raise AssertionError("prompt lacks an exact evidence-backed reference object")
    if "Return only valid JSON" not in prompt:
        raise AssertionError("prompt does not constrain the model response")
    if "Do not wrap the payload" not in prompt:
        raise AssertionError("prompt does not reject wrapper objects")
    if "ai_insight_v1, ai_insight" not in prompt:
        raise AssertionError("prompt does not reject known wrapper keys")
    if "final character must be }" not in prompt:
        raise AssertionError("prompt does not require complete JSON output")
    if "Do not use a generic references field" not in prompt:
        raise AssertionError("prompt does not reject generic references")
    if "validation_notes must be an array" not in prompt:
        raise AssertionError("prompt does not require validation_notes array")
    if "Do not add value, date, timestamp, or other fields to references" not in prompt:
        raise AssertionError("prompt does not reject reference extra fields")
    if "time_window must be an object with start and end" not in prompt:
        raise AssertionError("prompt does not require time_window object shape")
    if "Do not return time_window as a plain string" not in prompt:
        raise AssertionError("prompt does not reject string time_window")
    default_request = build_mistral_request(bundle, temperature=0.1)
    if default_request["max_tokens"] != DEFAULT_MAX_TOKENS:
        raise AssertionError("Mistral default max token budget drifted")
    mistral_request = build_mistral_request(bundle, max_tokens=700, temperature=0.1)
    if "anthropic_version" in mistral_request:
        raise AssertionError("Mistral request should not include Anthropic version")
    if not isinstance(mistral_request["messages"][0]["content"], str):
        raise AssertionError("Mistral request should use string message content")
    if provider_from_model_id("mistral.ministral-3-8b-instruct") != "mistral":
        raise AssertionError("Mistral provider inference failed")

    parsed = parse_bedrock_response(
        {"body": io.BytesIO(json.dumps(managed_payload).encode("utf-8"))},
    )
    if parsed["schema_version"] != "ai_insight_v1":
        raise AssertionError("direct JSON response parsing failed")
    mistral_parsed = parse_bedrock_response(
        {
            "body": io.BytesIO(
                json.dumps(
                    {"choices": [{"message": {"content": json.dumps(managed_payload)}}]},
                ).encode("utf-8"),
            ),
        },
    )
    if mistral_parsed["schema_version"] != "ai_insight_v1":
        raise AssertionError("Mistral choices response parsing failed")
    wrapped_parsed = parse_bedrock_response(
        {
            "body": io.BytesIO(
                json.dumps({"ai_insight": managed_payload}).encode("utf-8"),
            ),
        },
    )
    if wrapped_parsed["schema_version"] != "ai_insight_v1":
        raise AssertionError("exact ai_insight wrapper response parsing failed")
    mistral_wrapped_parsed = parse_bedrock_response(
        {
            "body": io.BytesIO(
                json.dumps(
                    {
                        "choices": [
                            {
                                "message": {
                                    "content": json.dumps(
                                        {"ai_insight": managed_payload},
                                    ),
                                },
                            },
                        ],
                    },
                ).encode("utf-8"),
            ),
        },
    )
    if mistral_wrapped_parsed["schema_version"] != "ai_insight_v1":
        raise AssertionError("Mistral ai_insight wrapper parsing failed")
    mistral_schema_wrapped_parsed = parse_bedrock_response(
        {
            "body": io.BytesIO(
                json.dumps(
                    {
                        "choices": [
                            {
                                "message": {
                                    "content": json.dumps(
                                        {"ai_insight_v1": managed_payload},
                                    ),
                                },
                            },
                        ],
                    },
                ).encode("utf-8"),
            ),
        },
    )
    if mistral_schema_wrapped_parsed["schema_version"] != "ai_insight_v1":
        raise AssertionError("Mistral ai_insight_v1 wrapper parsing failed")
    direct_schema_wrapped_parsed = parse_bedrock_response(
        {
            "body": io.BytesIO(
                json.dumps({"ai_insight_v1": managed_payload}).encode("utf-8"),
            ),
        },
    )
    if direct_schema_wrapped_parsed["schema_version"] != "ai_insight_v1":
        raise AssertionError("direct ai_insight_v1 wrapper parsing failed")
    unsafe_wrapper = parse_bedrock_response(
        {
            "body": io.BytesIO(
                json.dumps(
                    {
                        "choices": [
                            {
                                "message": {
                                    "content": json.dumps(
                                        {
                                            "ai_insight": managed_payload,
                                            "commentary": "unexpected wrapper field",
                                        },
                                    ),
                                },
                            },
                        ],
                    },
                ).encode("utf-8"),
            ),
        },
    )
    try:
        raise_for_validation_errors(
            unsafe_wrapper,
            "ai_insight",
            "phase17e_unsafe_wrapper",
        )
    except ValueError:
        pass
    else:
        raise AssertionError("unsafe wrapped Mistral response unexpectedly passed")
    unsafe_schema_wrapper = parse_bedrock_response(
        {
            "body": io.BytesIO(
                json.dumps(
                    {
                        "choices": [
                            {
                                "message": {
                                    "content": json.dumps(
                                        {
                                            "ai_insight_v1": managed_payload,
                                            "commentary": "unexpected wrapper field",
                                        },
                                    ),
                                },
                            },
                        ],
                    },
                ).encode("utf-8"),
            ),
        },
    )
    try:
        raise_for_validation_errors(
            unsafe_schema_wrapper,
            "ai_insight",
            "phase17i_unsafe_schema_wrapper",
        )
    except ValueError:
        pass
    else:
        raise AssertionError("unsafe ai_insight_v1 wrapper unexpectedly passed")
    phase17j_shape = parse_bedrock_response(
        {
            "body": io.BytesIO(
                json.dumps(
                    {
                        "choices": [
                            {
                                "message": {
                                    "content": json.dumps(
                                        {
                                            "schema_version": "ai_insight_v1",
                                            "generated_at": managed_payload["generated_at"],
                                            "insights": [
                                                {
                                                    "summary": "Demand risk remains watch.",
                                                    "risk_level": "watch",
                                                    "confidence": 0.85,
                                                    "references": [],
                                                    "validation_notes": "single note",
                                                },
                                            ],
                                        },
                                    ),
                                },
                            },
                        ],
                    },
                ).encode("utf-8"),
            ),
        },
    )
    try:
        raise_for_validation_errors(
            phase17j_shape,
            "ai_insight",
            "phase17k_schema_field_shape",
        )
    except ValueError as exc:
        text = "\n".join(getattr(exc, "errors", [str(exc)]))
        expected_fragments = [
            "'references' was unexpected",
            "'id' is a required property",
            "'title' is a required property",
            "'region' is a required property",
            "'time_window' is a required property",
            "'energy_references' is a required property",
            "'news_references' is a required property",
            "is not of type 'array'",
        ]
        missing = [fragment for fragment in expected_fragments if fragment not in text]
        if missing:
            raise AssertionError(
                f"Phase 17J schema-field failure changed unexpectedly: {missing}",
            ) from exc
    else:
        raise AssertionError("Phase 17J schema-field failure unexpectedly passed")
    phase17l_shape = parse_bedrock_response(
        {
            "body": io.BytesIO(
                json.dumps(
                    {
                        "choices": [
                            {
                                "message": {
                                    "content": json.dumps(
                                        {
                                            "schema_version": "ai_insight_v1",
                                            "generated_at": managed_payload["generated_at"],
                                            "insights": [
                                                {
                                                    "id": "phase17l-shape",
                                                    "title": "Object shape remains strict",
                                                    "summary": "Demand risk remains watch.",
                                                    "region": "GB",
                                                    "risk_level": "watch",
                                                    "confidence": 0.85,
                                                    "time_window": "2026-05-07 (10:03 UTC)",
                                                    "energy_references": [
                                                        {
                                                            "source": "Elexon",
                                                            "metric": "demand",
                                                            "reference": "latest",
                                                            "value": "25118 MW",
                                                        },
                                                    ],
                                                    "news_references": [
                                                        {
                                                            "publisher": "Energy Live News",
                                                            "title": "Market update",
                                                            "url": "https://example.com/news",
                                                        },
                                                    ],
                                                    "validation_notes": [
                                                        "Object-shape proof for Phase 17M.",
                                                    ],
                                                },
                                            ],
                                        },
                                    ),
                                },
                            },
                        ],
                    },
                ).encode("utf-8"),
            ),
        },
    )
    try:
        raise_for_validation_errors(
            phase17l_shape,
            "ai_insight",
            "phase17m_object_shape",
        )
    except ValueError as exc:
        text = "\n".join(getattr(exc, "errors", [str(exc)]))
        expected_fragments = [
            "'value' was unexpected",
            "time_window",
            "is not of type 'object'",
        ]
        missing = [fragment for fragment in expected_fragments if fragment not in text]
        if missing:
            raise AssertionError(
                f"Phase 17L object-shape failure changed unexpectedly: {missing}",
            ) from exc
    else:
        raise AssertionError("Phase 17L object-shape failure unexpectedly passed")
    fenced_parsed = parse_bedrock_response(
        {
            "body": io.BytesIO(
                json.dumps(
                    {
                        "choices": [
                            {
                                "message": {
                                    "content": "```json\n"
                                    + json.dumps(managed_payload)
                                    + "\n```",
                                },
                            },
                        ],
                    },
                ).encode("utf-8"),
            ),
        },
    )
    if fenced_parsed["schema_version"] != "ai_insight_v1":
        raise AssertionError("complete fenced Mistral response parsing failed")
    incomplete_fenced = {
        "body": io.BytesIO(
            json.dumps(
                {
                    "choices": [
                        {
                            "message": {
                                "content": "```json\n{\"schema_version\":\"ai_insight_v1\"",
                            },
                        },
                    ],
                },
            ).encode("utf-8"),
        ),
    }
    try:
        parse_bedrock_response(incomplete_fenced)
    except ManagedAIResponseError as exc:
        if "incomplete markdown fence" not in str(exc):
            raise AssertionError("incomplete fenced JSON used the wrong error") from exc
    else:
        raise AssertionError("incomplete fenced Mistral response unexpectedly parsed")
    try:
        parse_bedrock_response(
            {
                "body": io.BytesIO(
                    json.dumps(
                        {
                            "choices": [
                                {
                                    "message": {
                                        "content": "{\"schema_version\":\"ai_insight_v1\"",
                                    },
                                },
                            ],
                        },
                    ).encode("utf-8"),
                ),
            },
        )
    except ManagedAIResponseError as exc:
        if "appears truncated" not in str(exc):
            raise AssertionError("truncated JSON used the wrong error") from exc
    else:
        raise AssertionError("truncated Mistral response unexpectedly parsed")

    handlers = load_handler_module()
    assert_bedrock_client_timeout_config(handlers)
    run_id = generate_run_id(
        now=dt.datetime(2026, 5, 22, 10, 30, 0, tzinfo=dt.UTC),
        suffix="17a00001",
    )
    run_managed_success_path(
        handlers,
        run_id,
        bundle,
        managed_payload,
        model_id="test.bedrock-model-v1",
        expected_provider="anthropic",
        response_shape="anthropic",
    )
    run_managed_success_path(
        handlers,
        run_id,
        bundle,
        managed_payload,
        model_id="mistral.ministral-3-8b-instruct",
        expected_provider="mistral",
        response_shape="mistral",
    )
    run_managed_success_path(
        handlers,
        run_id,
        bundle,
        managed_payload_with_reference_drift,
        model_id="mistral.ministral-3-8b-instruct",
        expected_provider="mistral",
        response_shape="mistral",
    )
    run_managed_failure_path(handlers, run_id, bundle)
    run_managed_failure_path(handlers, run_id, bundle, payload=missing_metric)
    run_managed_timeout_path(handlers, run_id, bundle)

    print(f"Phase 17 managed AI adapter self-check passed for {run_id}")
    return 0


def run_managed_success_path(
    handlers: Any,
    run_id: str,
    bundle: dict[str, Any],
    managed_payload: dict[str, Any],
    model_id: str,
    expected_provider: str,
    response_shape: str,
) -> None:
    s3 = MemoryS3()
    lake_bucket = "energy-market-lake-test"
    dashboard_bucket = "energy-market-dashboard-test"
    bundle_key = artifact_key("ai_input_bundle", run_id)
    write_s3_json(s3, lake_bucket, bundle_key, bundle)

    fake_bedrock = FakeBedrock(
        managed_payload,
        expected_max_tokens=700,
        expected_temperature=0.1,
        expected_provider=expected_provider,
        response_shape=response_shape,
    )
    handlers._bedrock_client = lambda: fake_bedrock
    state = handlers.handle_event(
        {
            "action": "MergeAiInsightManaged",
            "run_id": run_id,
            "lake_bucket": lake_bucket,
            "dashboard_bucket": dashboard_bucket,
            "artifacts": {"ai_input_bundle": bundle_key},
            "bedrock_model_id": model_id,
            "bedrock_max_tokens": 700,
            "bedrock_temperature": 0.1,
        },
        s3,
    )

    if state["status"] != "ai_insight_managed":
        raise AssertionError("managed merge status was not returned")
    if state["summary"]["ai_provider"] != "bedrock":
        raise AssertionError("managed merge did not record Bedrock provider")
    if fake_bedrock.calls[0]["modelId"] != model_id:
        raise AssertionError("model ID was not passed to Bedrock")
    if state["summary"]["bedrock_provider"] != "auto":
        raise AssertionError("provider should default to auto in state summary")

    ai_key = artifact_key("ai_insight", run_id)
    payload = json.loads(s3.objects[(lake_bucket, ai_key)].decode("utf-8"))
    raise_for_validation_errors(payload, "ai_insight", "phase17a_written_payload")
    if set(payload["insights"][0]["energy_references"][0]) != {
        "source",
        "metric",
        "reference",
    }:
        raise AssertionError("managed merge wrote an invalid energy reference shape")
    if set(payload["insights"][0]["news_references"][0]) != {
        "publisher",
        "title",
        "url",
    }:
        raise AssertionError("managed merge wrote an invalid news reference shape")


def run_managed_failure_path(
    handlers: Any,
    run_id: str,
    bundle: dict[str, Any],
    *,
    payload: dict[str, Any] | None = None,
) -> None:
    s3 = MemoryS3()
    lake_bucket = "energy-market-lake-test"
    dashboard_bucket = "energy-market-dashboard-test"
    bundle_key = artifact_key("ai_input_bundle", run_id)
    write_s3_json(s3, lake_bucket, bundle_key, bundle)

    handlers._bedrock_client = lambda: FakeBedrock(
        payload if payload is not None else {"schema_version": "bad"},
    )
    try:
        handlers.handle_event(
            {
                "action": "MergeAiInsightManaged",
                "run_id": run_id,
                "lake_bucket": lake_bucket,
                "dashboard_bucket": dashboard_bucket,
                "artifacts": {"ai_input_bundle": bundle_key},
                "bedrock_model_id": "test.bedrock-model-v1",
            },
            s3,
        )
    except ValueError:
        pass
    else:
        raise AssertionError("invalid managed AI output unexpectedly passed")

    failed_key = failed_payload_key("merge_ai_insight_managed", run_id)
    if (lake_bucket, failed_key) not in s3.objects:
        raise AssertionError("managed AI validation failure was not quarantined")
    if (lake_bucket, artifact_key("ai_insight", run_id)) in s3.objects:
        raise AssertionError("invalid managed output was written as a valid insight")


def assert_bedrock_client_timeout_config(handlers: Any) -> None:
    config = handlers._bedrock_client_config()
    if config.connect_timeout != 5 or config.read_timeout != 60:
        raise AssertionError("default Bedrock client timeouts drifted")
    if config.retries != {"mode": "standard", "total_max_attempts": 1}:
        raise AssertionError("default Bedrock retry boundary drifted")

    with patch.dict(
        os.environ,
        {
            "BEDROCK_CONNECT_TIMEOUT_SECONDS": "7",
            "BEDROCK_READ_TIMEOUT_SECONDS": "70",
            "BEDROCK_MAX_ATTEMPTS": "2",
        },
    ):
        configured = handlers._bedrock_client_config()
    if configured.connect_timeout != 7 or configured.read_timeout != 70:
        raise AssertionError("configured Bedrock client timeouts were ignored")
    if configured.retries != {"mode": "standard", "total_max_attempts": 2}:
        raise AssertionError("configured Bedrock attempts were ignored")


def run_managed_timeout_path(
    handlers: Any,
    run_id: str,
    bundle: dict[str, Any],
) -> None:
    s3 = MemoryS3()
    lake_bucket = "energy-market-lake-test"
    dashboard_bucket = "energy-market-dashboard-test"
    bundle_key = artifact_key("ai_input_bundle", run_id)
    write_s3_json(s3, lake_bucket, bundle_key, bundle)

    handlers._bedrock_client = TimeoutBedrock
    try:
        handlers.handle_event(
            {
                "action": "MergeAiInsightManaged",
                "run_id": run_id,
                "lake_bucket": lake_bucket,
                "dashboard_bucket": dashboard_bucket,
                "artifacts": {"ai_input_bundle": bundle_key},
                "bedrock_model_id": "test.bedrock-model-v1",
            },
            s3,
        )
    except handlers.ManagedAITimeoutError as exc:
        if "not written or published" not in str(exc):
            raise AssertionError("managed timeout error lost the safety outcome") from exc
    else:
        raise AssertionError("Bedrock read timeout unexpectedly passed")

    failed_key = failed_payload_key("merge_ai_insight_managed", run_id)
    if (lake_bucket, failed_key) not in s3.objects:
        raise AssertionError("managed timeout did not write a failed record")
    failed_record = json.loads(s3.objects[(lake_bucket, failed_key)].decode("utf-8"))
    if failed_record["schema_name"] != "ai_insight_v1":
        raise AssertionError("managed timeout failed record lost its schema boundary")
    if (lake_bucket, artifact_key("ai_insight", run_id)) in s3.objects:
        raise AssertionError("managed timeout wrote an ai_insight artifact")
    if any(bucket == dashboard_bucket for bucket, _ in s3.objects):
        raise AssertionError("managed timeout wrote a dashboard artifact")


if __name__ == "__main__":
    raise SystemExit(main())

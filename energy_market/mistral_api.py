"""Pinned direct HTTPS adapter for local evaluation; no SDK, secret lookup or retries."""
from __future__ import annotations

import datetime as dt
import http.client
import json
import socket
import time
from typing import Any

from energy_market.ai_orchestration import SCHEMA_DIR
from energy_market.retirement_candidates import (
    CandidateError, CandidateResult, MAX_RESPONSE_BYTES, MISTRAL_MODEL, _request, _result,
    PreparedRequest, serialize_request,
)


def https_transport(body: bytes, api_key: str) -> tuple[int, bytes]:
    """Fixed global endpoint, verified TLS, no redirects; separate connect/read limits.

    Global processing is deliberate and remains subject to pre-evaluation privacy
    approval. No workflow or environment endpoint overrides are accepted.
    """
    connection = http.client.HTTPSConnection("api.mistral.ai", timeout=5)
    try:
        connection.connect()
        connection.sock.settimeout(60)
        connection.request("POST", "/v1/chat/completions", body=body, headers={
            "Authorization": "Bearer " + api_key, "Content-Type": "application/json",
        })
        response = connection.getresponse()
        # Never read provider error bodies or follow redirects.
        if response.status != 200:
            return response.status, b""
        data = response.read(MAX_RESPONSE_BYTES + 1)
        if len(data) > MAX_RESPONSE_BYTES:
            raise CandidateError("response_size")
        return response.status, data
    finally:
        connection.close()


def prepare_mistral_request(bundle: dict, *, as_of: dt.datetime,
                            max_tokens: int = 1600) -> PreparedRequest:
    prompt = _request(bundle, as_of, max_tokens)
    schema = json.loads((SCHEMA_DIR / "ai_insight_v1.schema.json").read_text())
    request = {"model": MISTRAL_MODEL, "messages": [{"role": "user", "content": prompt}],
               "max_tokens": max_tokens, "temperature": 0.2,
               "response_format": {"type": "json_schema", "json_schema": {
                   "name": "ai_insight_v1", "schema": schema, "strict": True}}}
    if len(prompt.encode()) + len(json.dumps(schema).encode()) > 12000:
        raise CandidateError("input_budget")
    return serialize_request(MISTRAL_MODEL, request)


def invoke_mistral(bundle: dict, *, api_key: str, as_of: dt.datetime,
                   transport: Any = https_transport, max_tokens: int = 1600,
                   prepared_request: PreparedRequest | None = None) -> CandidateResult:
    expected = prepare_mistral_request(bundle, as_of=as_of, max_tokens=max_tokens)
    if prepared_request is not None and prepared_request != expected:
        raise CandidateError("request_changed")
    request = expected if prepared_request is None else prepared_request
    if not isinstance(api_key, str) or not api_key or any(ord(c) < 33 or ord(c) > 126 for c in api_key):
        raise CandidateError("credential")
    started = time.monotonic()
    try:
        status, raw = transport(request.body, api_key)
    except CandidateError:
        raise
    except (TimeoutError, socket.timeout):
        raise CandidateError("timeout") from None
    except Exception:
        raise CandidateError("transport") from None
    if status != 200:
        code = ("authentication" if status in (401, 403) else "rate_limit" if status == 429
                else "server" if status >= 500 else "redirect" if 300 <= status < 400 else "request")
        raise CandidateError(code)
    try:
        if len(raw) > MAX_RESPONSE_BYTES:
            raise CandidateError("response_size")
        response = json.loads(raw)
        if response.get("model") != MISTRAL_MODEL:
            raise CandidateError("model")
        if len(response["choices"]) != 1:
            raise CandidateError("choices")
        choice = response["choices"][0]
        if choice["finish_reason"] != "stop" or choice["message"].get("refusal"):
            raise CandidateError("finish_reason")
        return _result(choice["message"]["content"], bundle, MISTRAL_MODEL, "stop",
                       response["usage"], "prompt_tokens", "completion_tokens", started)
    except CandidateError:
        raise
    except Exception:
        raise CandidateError("malformed_response") from None

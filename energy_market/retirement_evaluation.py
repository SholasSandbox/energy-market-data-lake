"""Local evaluation controls. No clients, credentials, persistence or network discovery.

A ledger is single-process and single-session; unknown outcomes retain full cost.
This preparation does not authorize inference or verify tokenizers/prices.
"""
from dataclasses import dataclass
from decimal import Decimal

from energy_market.retirement_candidates import CandidateError, MISTRAL_MODEL, NOVA_MODEL, PreparedRequest


@dataclass(frozen=True)
class Rate:
    input_per_million: Decimal
    output_per_million: Decimal

    def __post_init__(self):
        for value in (self.input_per_million, self.output_per_million):
            if not isinstance(value, Decimal) or not value.is_finite() or value <= 0:
                raise ValueError('positive finite Decimal rates required')

    def cost(self, input_tokens, output_tokens):
        return (input_tokens * self.input_per_million +
                output_tokens * self.output_per_million) / Decimal(1000000)


class Ledger:
    """Reserve full configured token allowances; never refund uncertainty.

    Keep reservations even after known success for a conservative ceiling. Returned
    usage is informational, not authority to release capacity for further attempts.
    Do not reuse a new ledger to resume a paid run: durable recovery is not built.
    With estimated accounting these allowances are conservative reservations,
    not provider-enforced pre-dispatch input limits or guaranteed invoice caps.
    """
    def __init__(self, rates, *, attempts=48, dollars=Decimal('0.50')):
        if not rates or not set(rates) <= {MISTRAL_MODEL, NOVA_MODEL}:
            raise ValueError('allowlisted candidate rate table required')
        if type(attempts) is not int or not 1 <= attempts <= 48:
            raise ValueError('attempt ceiling')
        if not isinstance(dollars, Decimal) or not dollars.is_finite() or not 0 < dollars <= Decimal('0.50'):
            raise ValueError('cost ceiling')
        self.rates = dict(rates)
        self.max_attempts, self.limit = attempts, dollars
        self.attempts = 0
        self.reserved = Decimal(0)
        self.halted = False

    def reserve(self, model, input_tokens, output_tokens=1600):
        if self.halted:
            raise CandidateError('evaluation_halted')
        if model not in self.rates:
            raise CandidateError('model')
        if (type(input_tokens) is not int or not 1 <= input_tokens <= 12000 or
                type(output_tokens) is not int or not 1 <= output_tokens <= 1600):
            raise CandidateError('token_budget')
        # Reserve full input allowance, even when the preflight count is smaller.
        cost = self.rates[model].cost(12000, output_tokens)
        if self.attempts >= self.max_attempts or self.reserved + cost > self.limit:
            raise CandidateError('evaluation_budget')
        self.attempts += 1
        self.reserved += cost
        return cost

    def attempt(self, model, input_tokens, dispatch):
        """Caller must supply validated exact evidence or an accepted estimate.

        No retries. Generic exceptions and all rejected results halt the screen.
        Only allowlisted metadata leaves this boundary; no exception text retained.
        """
        reservation = self.reserve(model, input_tokens)
        record = {'attempt': self.attempts, 'model': model,
                  'reserved_usd': str(reservation), 'outcome': 'failed',
                  'manual_numeric_review': 'pending'}
        try:
            result = dispatch()
            if (result.model != model or type(result.input_tokens) is not int or
                    type(result.output_tokens) is not int or
                    result.input_tokens < 0 or result.output_tokens < 0):
                raise CandidateError('result_controls')
            record.update(input_tokens=result.input_tokens,
                          output_tokens=result.output_tokens,
                          usage_cost_usd=str(self.rates[model].cost(
                              result.input_tokens, result.output_tokens)))
            if (result.input_tokens > 12000 or result.output_tokens > 1600 or
                    not 0 <= result.latency_seconds <= 60):
                raise CandidateError('result_controls')
            record.update(outcome='validated', latency_seconds=result.latency_seconds)
        except Exception:
            self.halted = True
            record['outcome'] = 'failed_unknown_or_rejected'
        return record


@dataclass(frozen=True)
class TokenEvidence:
    """Full provider-request accounting evidence, supplied by a future verifier.

    Digest must include messages, schema, roles and all token-bearing wrappers.
    A prompt-only estimate or bytes/4 must never be labelled verified. This data
    structure validates evidence binding; it does not implement a tokenizer.
    """
    model: str
    request_sha256: str
    input_tokens: int
    method: str
    verified: bool = False
    counter_version: str = ""
    location: str = ""


def require_token_evidence(model, request_bytes, evidence):
    """Fail closed before a future paid dispatch; no provider calls here."""
    import hashlib
    if (not isinstance(evidence, TokenEvidence) or evidence.verified is not True or
            evidence.method not in {'provider_count_api', 'validated_full_request_tokenizer'} or
            evidence.model != model or
            evidence.request_sha256 != hashlib.sha256(request_bytes).hexdigest() or
            type(evidence.input_tokens) is not int or not 1 <= evidence.input_tokens <= 12000):
        raise CandidateError('token_accounting_unverified')
    return evidence.input_tokens


def count_nova_request(client, request: PreparedRequest) -> TokenEvidence:
    """Non-inference counter using an injected London client; no fallback estimate.

    Support/access must be established by a successful exact-model CountTokens
    response. Only the current text-only Converse request shape is accepted.
    The SDK operation carries chat framing to the model-specific counter; JSON
    serialization, model ID and generation settings bind the evidence digest.
    """
    try:
        parameters = request.parameters()
        if (request.model != NOVA_MODEL or
                set(parameters) != {"modelId", "messages", "inferenceConfig"} or
                parameters["modelId"] != NOVA_MODEL or
                client.meta.region_name != "eu-west-2"):
            raise CandidateError("token_accounting_unverified")
        response = client.count_tokens(modelId=NOVA_MODEL,
                                       input={"converse": {"messages": parameters["messages"]}})
        count = response["inputTokens"]
        evidence = TokenEvidence(request.model, request.sha256, count,
                                 "provider_count_api", True,
                                 "bedrock-runtime/CountTokens/2023-09-30", "eu-west-2")
        require_token_evidence(request.model, request.body, evidence)
        return evidence
    except Exception:
        # Unsupported model, entitlement, malformed usage and network failures all
        # fail closed. Do not retain provider response bodies or exception text.
        raise CandidateError("token_accounting_unverified") from None


def attempt_prepared(ledger, request: PreparedRequest, evidence: TokenEvidence, dispatch):
    """Future evaluator boundary: count proof precedes every reservation/dispatch.

    The caller supplies an evidence-checked counter; this verifies binding only.
    No live mode or credential/client discovery is introduced by this function.
    """
    if (not isinstance(evidence, TokenEvidence) or
            not evidence.counter_version or not evidence.location):
        raise CandidateError("token_accounting_unverified")
    count = require_token_evidence(request.model, request.body, evidence)
    def checked_dispatch():
        result = dispatch(request)
        if result.input_tokens != count:
            raise CandidateError("token_accounting_mismatch")
        return result
    return ledger.attempt(request.model, count, checked_dispatch)


MISTRAL_TOKENIZER_VERSION = 'mistral-common/1.13.0/tekken-v13'
MISTRAL_TOKENIZER_SHA256 = '600bb27946565481ecf51ba8aee252e49b9a68507866080ac9c30185bb312843'


@dataclass(frozen=True)
class TokenEstimate:
    """Request-bound cost estimate, explicitly not verified provider accounting."""
    model: str
    request_sha256: str
    input_tokens: int
    tokenizer_version: str
    tokenizer_sha256: str
    method: str = 'official_local_chat_tokenizer_estimate'


def require_mistral_estimate(request, estimate):
    if (not isinstance(estimate, TokenEstimate) or request.model != MISTRAL_MODEL or
            estimate.model != MISTRAL_MODEL or estimate.request_sha256 != request.sha256 or
            estimate.method != 'official_local_chat_tokenizer_estimate' or
            estimate.tokenizer_version != MISTRAL_TOKENIZER_VERSION or
            estimate.tokenizer_sha256 != MISTRAL_TOKENIZER_SHA256 or
            type(estimate.input_tokens) is not int or not 1 <= estimate.input_tokens <= 12000):
        raise CandidateError('token_estimate_invalid')
    return estimate.input_tokens


def attempt_estimated(ledger, request, estimate, dispatch):
    """Owner-approved estimation policy; reserve full allowances, reconcile usage.

    A difference from the estimate is expected and does not itself reject output.
    Returned usage above the reserved token allowances halts the screen. A local
    reservation is not a provider-enforced dollar or pre-dispatch token guarantee.
    """
    count = require_mistral_estimate(request, estimate)
    record = ledger.attempt(request.model, count, lambda: dispatch(request))
    record.update(token_accounting='local_estimate', estimated_input_tokens=count,
                  estimated_cost_at_output_cap_usd=str(ledger.rates[request.model].cost(count, 1600)),
                  input_reservation_tokens=12000, output_reservation_tokens=1600,
                  input_reservation_headroom_tokens=12000 - count,
                  usage_reconciliation='unavailable')
    if 'input_tokens' in record:
        record.update(input_estimate_delta=record['input_tokens'] - count,
                      usage_reconciliation=('within_reservation' if
                          record['input_tokens'] <= 12000 and record['output_tokens'] <= 1600
                          else 'reservation_exceeded'))
    if ledger.attempts == 1:
        record['first_usage_reconciliation'] = record['usage_reconciliation']
    return record

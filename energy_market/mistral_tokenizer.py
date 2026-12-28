"""Optional local cost estimator. No provider clients, keys or network discovery.

The official tokenizer counts prompt/schema text and chat framing. Hosted schema
expansion is not proven. This module never promotes an estimate to TokenEvidence.
"""
import hashlib
import importlib.metadata
from pathlib import Path

from energy_market.retirement_candidates import CandidateError, MISTRAL_MODEL
from energy_market.retirement_evaluation import (
    TokenEstimate, MISTRAL_TOKENIZER_SHA256, MISTRAL_TOKENIZER_VERSION,
)


def load_mistral_tokenizer(path):
    if (hashlib.sha256(Path(path).read_bytes()).hexdigest() != MISTRAL_TOKENIZER_SHA256 or
            importlib.metadata.version('mistral-common') != '1.13.0'):
        raise CandidateError('tokenizer_pin')
    from mistral_common.tokens.tokenizers.mistral import MistralTokenizer
    tokenizer = MistralTokenizer.from_file(str(path))
    if type(tokenizer.instruct_tokenizer).__name__ != 'InstructTokenizerV13':
        raise CandidateError('tokenizer_pin')
    return tokenizer


def estimate_mistral_request(tokenizer, request):
    from mistral_common.protocol.instruct.request import ChatCompletionRequest
    parameters = request.parameters()
    if (request.model != MISTRAL_MODEL or parameters.get('model') != MISTRAL_MODEL or
            set(parameters) != {'model', 'messages', 'max_tokens', 'temperature', 'response_format'}):
        raise CandidateError('token_estimate_invalid')
    tokens = tokenizer.encode_chat_completion(ChatCompletionRequest.from_openai(**parameters)).tokens
    return TokenEstimate(request.model, request.sha256, len(tokens),
                         MISTRAL_TOKENIZER_VERSION, MISTRAL_TOKENIZER_SHA256)

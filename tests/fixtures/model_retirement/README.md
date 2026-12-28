# Local model-retirement screen

Run `.venv/bin/python scripts/check_model_retirement_offline.py` from the repository root.
No credentials or network access are required. The script blocks socket connections.

The manifest pins twelve synthetic cases with SHA-256 hashes and a frozen evaluation
instant: six ordinary demand/price combinations, two longer context bundles, two
zero/negative/fractional numeric-reference cases, one stale record and one explicit
instruction injection. All source URLs use example.org. No P3 evidence, holdout
answers, copied RSS content or private locators are included. Expected output is a
hand-authored test oracle, not a model result. Numeric checks record source values
and units; the offline test checks the oracle, not arbitrary model prose.

Both candidates pass through canonical schema validation, existing bounded reference
normalization and input-source membership checks. Missing identity fields are never
invented. This local boundary has no publication API and is not wired into Lambda.
The existing production handler, quarantine/notification path, defaults and schema
remain unchanged. The script makes forty successful fake calls (ten eligible cases,
two routes, twice); four blocked case/route combinations are repeated twice without
calling their transports. This does not measure quality, actual cost or service latency.

Direct Mistral uses standard-library HTTPS with verified TLS, a fixed global hostname,
5-second connect timeout, 60-second socket read timeout, a 256 KiB response cap,
no redirects and no retries. A monotonic elapsed-time check rejects late results;
socket timeouts are not a hard total wall-clock deadline. The global endpoint remains
subject to data-processing approval. The complete canonical schema is sent as-is;
provider keyword acceptance remains unverified. No dependency was added.

Nova uses only an injected Converse client, a fixed model ID and a 1,600-token output
limit. Before any live use the caller must configure that client with the existing
5/60-second limits and one total attempt. No client or credential is discovered here.
The adapters emit only fixed error codes and bounded model/usage/finish/elapsed
metadata. They do not log prompts, credentials or provider error bodies.

Freshness checks use explicit 36-hour energy and 168-hour news limits as local
screening assumptions. Known instruction markers block this fixture; this is not a
complete injection defense. Arbitrary numeric claims, units and novel attacks need
manual review during a separately authorized evaluation. UTF-8 byte limits are a
conservative local request screen, not verified provider token accounting; a live
runner still needs confirmed tokenizer accounting, reserved-cost/attempt ledger,
regional lifecycle/access/pricing checks and authorization. No live runner or spend
ledger is introduced by this offline slice.

Next: review these fixtures, then prepare a separately bounded evaluation runner.
Handler selection, secret management, infrastructure, promotion, and live canary are
pending; no winner is selected. Programme P3 remains separately gated.

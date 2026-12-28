#!/usr/bin/env python3
"""Prepare or execute exactly one explicitly authorized synthetic Mistral call."""
import argparse
import datetime as dt
from decimal import Decimal
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from energy_market.mistral_api import prepare_mistral_request
from energy_market.mistral_tokenizer import load_mistral_tokenizer, estimate_mistral_request
from energy_market.retirement_candidates import CandidateError
from energy_market.retirement_evaluation import Rate
from energy_market.retirement_first_call import first_fixture, prepare, run_first, live_operation


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode', choices=['prepare', 'run-first'])
    parser.add_argument('--directory', required=True, type=Path)
    parser.add_argument('--tokenizer-file', required=True, type=Path)
    parser.add_argument('--previous-directory', type=Path,
                        help='Prepare one changed-request retest linked to the reviewed first attempt')
    parser.add_argument('--input-rate', type=Decimal, default=Decimal('0.15'))
    parser.add_argument('--output-rate', type=Decimal, default=Decimal('0.15'))
    parser.add_argument('--price-checked-date', default=dt.datetime.now(dt.UTC).date().isoformat())
    parser.add_argument('--key-env', default='MISTRAL_API_KEY')
    parser.add_argument('--authorization-id')
    parser.add_argument('--privacy-review-ref')
    parser.add_argument('--accept-global-processing', action='store_true')
    parser.add_argument('--authorize-paid-call', action='store_true')
    args = parser.parse_args()
    try:
        _, _, bundle, instant = first_fixture()
        request = prepare_mistral_request(bundle, as_of=instant)
        estimate = estimate_mistral_request(load_mistral_tokenizer(args.tokenizer_file), request)
        if args.mode == 'prepare':
            result = prepare(args.directory, Rate(args.input_rate, args.output_rate),
                             args.price_checked_date, estimate,
                             previous_directory=args.previous_directory)
        else:
            result = run_first(args.directory, estimate=estimate,
                               authorization_id=args.authorization_id,
                               privacy_review_ref=args.privacy_review_ref,
                               accept_global_processing=args.accept_global_processing,
                               authorize_paid_call=args.authorize_paid_call,
                               operation=live_operation(args.key_env))
        print(json.dumps(result, sort_keys=True))
        return 0 if result.get('outcome', 'prepared') in ('prepared', 'validated') else 1
    except CandidateError as error:
        print(json.dumps({'status': 'blocked', 'code': error.code}))
    except Exception:
        print(json.dumps({'status': 'blocked', 'code': 'local_preflight_or_capture_failure'}))
    return 1


if __name__ == '__main__':
    raise SystemExit(main())

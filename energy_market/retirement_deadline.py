"""Local single-call wall-clock supervisor; no client/credential discovery."""
from dataclasses import asdict
import json
import math
import multiprocessing
from pathlib import Path
import tempfile
import time

from energy_market.retirement_candidates import CandidateError, CandidateResult, MAX_RESPONSE_BYTES


def _worker(operation, output_path):
    try:
        result = operation()
        if not isinstance(result, CandidateResult):
            raise ValueError('result shape')
        encoded = json.dumps(asdict(result), allow_nan=False).encode('utf-8')
        if len(encoded) > MAX_RESPONSE_BYTES + 4096:
            raise ValueError('result size')
        Path(output_path).write_bytes(encoded)
    except BaseException:
        # Never serialize provider exceptions, headers or authentication values.
        return


def within_deadline(operation, *, seconds=60):
    """Execute one picklable injected operation, including startup/serialization.

    A process, rather than an abandoned thread, bounds local execution. Killing
    it cannot cancel provider billing. Caller must reserve before entering this
    boundary and halt on failure/interrupt. No retry, automatic resume or fallback.
    """
    if (isinstance(seconds, bool) or not isinstance(seconds, (int, float)) or
            not math.isfinite(seconds) or not 0 < seconds <= 60):
        raise ValueError('deadline must be positive and no greater than 60 seconds')
    started = time.monotonic()
    with tempfile.TemporaryDirectory(prefix='retirement-result-') as directory:
        path = Path(directory) / 'result.json'
        process = multiprocessing.get_context('spawn').Process(
            target=_worker, args=(operation, str(path)), daemon=True)
        try:
            process.start()
            process.join(max(0, seconds - (time.monotonic() - started)))
            if process.is_alive() or time.monotonic() - started > seconds:
                raise CandidateError('deadline')
            if process.exitcode != 0 or not path.exists():
                raise CandidateError('worker_failed')
            raw = path.read_bytes()
            if len(raw) > MAX_RESPONSE_BYTES + 4096:
                raise CandidateError('response_size')
            try:
                return CandidateResult(**json.loads(raw))
            except Exception:
                raise CandidateError('worker_failed') from None
        except (CandidateError, KeyboardInterrupt, SystemExit):
            raise
        except Exception:
            raise CandidateError('worker_failed') from None
        finally:
            if process.is_alive():
                process.terminate()
                process.join(1)
                if process.is_alive():
                    process.kill()
                    process.join(1)
            process.close()

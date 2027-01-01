"""Run in the sibling PPA environment with its project root on PYTHONPATH."""

import json
import sys
from pathlib import Path

from ppa_mc import Config, summarise, value_ppa
from wind_ppa import WindConfig, value_wind_ppa


def references():
    for name, config, model in [
        ("Solar", Config(ppa_price=65, n_paths=64), value_ppa),
        ("Wind", WindConfig(n_paths=64), value_wind_ppa),
    ]:
        summary = summarise(model(config).paths)
        yield {
            "name": name,
            "strike": config.ppa_price,
            "paths": config.n_paths,
            "seed": config.seed,
            "years": config.years,
            "npv": summary["expected_npv_gbp"],
            "capture": summary["mean_capture_gbp_mwh"],
        }


if __name__ == "__main__":
    Path(sys.argv[1]).write_text(
        json.dumps(list(references()), allow_nan=False, indent=2)
    )

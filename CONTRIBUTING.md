# Contributing

Use Python 3.11+, install `pip install -e '.[dev]'`, add tests to every changed behavior, run `pytest -q` and `python scripts/verify_local.py`. For platform changes, explain state-machine transitions, security effects, recovery behavior, and migration strategy. Keep API keys and source datasets out of commits; provide sanitized synthetic fixtures. Do not claim Docker/Kubernetes/Airflow or cloud support was verified without recording actual integration evidence.

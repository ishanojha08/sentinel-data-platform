PYTHON ?= python
export PYTHONPATH := src
.PHONY: install test lint demo benchmark serve seed compose-up compose-down docker-test status integration evidence
install:
	$(PYTHON) -m pip install -e '.[dev]'
test:
	$(PYTHON) -m pytest -q
lint:
	$(PYTHON) -m compileall -q src tests
	$(PYTHON) scripts/static_audit.py
demo:
	$(PYTHON) -m sentinel_platform demo
benchmark:
	$(PYTHON) -m sentinel_platform benchmark --runs 100 --rows 1000
serve:
	$(PYTHON) -m uvicorn sentinel_platform.api:create_app --factory --host 127.0.0.1 --port 8000
seed:
	$(PYTHON) -m sentinel_platform seed
compose-up:
	docker compose up -d --build
compose-down:
	docker compose down
integration:
	bash scripts/docker_smoke.sh
status:
	$(PYTHON) scripts/assess_resume_claims.py

.PHONY: install test lint demo benchmark benchmark-producer distributed-benchmark chaos-verify up topics start-flink sample smoke down clean observed-up status chaos archive-help reference-recovery
PYTHON ?= python
TICKS ?= 12000

install:
	$(PYTHON) -m pip install -e ".[all]"

test:
	$(PYTHON) -m pytest -q

lint:
	$(PYTHON) -m compileall -q src scripts
	$(PYTHON) scripts/check_static_contracts.py

demo:
	$(PYTHON) -m marketpulse.cli generate --ticks 5000 --duplicate-rate .02 --output artifacts/demo.jsonl
	$(PYTHON) -m marketpulse.cli reference --input artifacts/demo.jsonl --output artifacts/demo_reference.json

benchmark:
	$(PYTHON) -m marketpulse.cli benchmark-reference --ticks 100000 --output artifacts/reference_benchmark.json

reference-recovery:
	$(PYTHON) scripts/verify_reference_recovery.py --ticks 25000 --output artifacts/local_recovery_verification.json

up:
	docker compose up --build -d

topics:
	bash scripts/bootstrap.sh

start-flink:
	bash scripts/submit_flink.sh

sample:
	docker compose --profile tools run --rm producer python -m marketpulse.cli publish --ticks $(TICKS)

smoke:
	bash scripts/integration_smoke.sh

status:
	$(PYTHON) scripts/check_flink_status.py

chaos:
	bash scripts/chaos_worker_restart.sh

observed-up:
	docker compose --profile observability up -d

down:
	docker compose --profile observability --profile tools down

clean:
	@echo "WARNING: This DELETES all local MarketPulse broker, ClickHouse and Flink data."
	@echo "Run explicitly: docker compose down --volumes --remove-orphans"

archive-help:
	@echo 'Optional: pip install -e ".[archive]"; python -m marketpulse.archive --help'

benchmark-producer:
	bash scripts/benchmark_producer.sh

distributed-benchmark:
	$(PYTHON) scripts/benchmark_distributed.py --ticks $(TICKS)

chaos-verify:
	bash scripts/chaos_verification.sh

# Local commands. SPEC §13.3.
# Variables from .env (DATA_ROOT, POSTGRES_PASSWORD, ...) are read as make variables.
-include .env

VENV ?= /Volumes/WD_BLACK/saas-revenue-intelligence/venv
DRIVE ?= /Volumes/WD_BLACK
MIN_FREE_GB ?= 20
PROFILES ?= core

COMPOSE := docker compose
PROFILE_FLAGS := $(foreach p,$(PROFILES),--profile $(p))
MYPY := $(VENV)/bin/mypy --config-file ../pyproject.toml

.PHONY: check-drive up down stats lint test

check-drive:
	@mount | grep -q " on $(DRIVE) (" || { echo "check-drive: $(DRIVE) is not mounted; plug in the external drive." >&2; exit 1; }
	@free_gb=$$(df -Pk "$(DRIVE)" | awk 'NR==2 {print int($$4 / 1024 / 1024)}'); \
	if [ "$$free_gb" -lt "$(MIN_FREE_GB)" ]; then \
		echo "check-drive: $(DRIVE) has $${free_gb} GB free; need at least $(MIN_FREE_GB) GB." >&2; exit 1; \
	fi; \
	echo "check-drive: $(DRIVE) mounted, $${free_gb} GB free."

up: check-drive
	$(COMPOSE) $(PROFILE_FLAGS) up -d

down:
	$(COMPOSE) --profile '*' down

stats:
	@ids=$$(docker ps -q --filter label=com.docker.compose.project=saas); \
	if [ -z "$$ids" ]; then echo "stats: no saas containers running."; \
	else docker stats --no-stream --format 'table {{.Name}}\t{{.MemUsage}}\t{{.MemPerc}}' $$ids; fi

lint:
	$(VENV)/bin/ruff check .
	$(VENV)/bin/ruff format --check .
	cd simulator && $(MYPY) simulator tests
	cd mock-services && $(MYPY) mock_services tests

# Integration tests use the compose Postgres (make up first). Not echoed: holds a password.
test:
	@TEST_ADMIN_DSN="postgresql://postgres:$(POSTGRES_PASSWORD)@127.0.0.1:55434/postgres" \
		$(VENV)/bin/pytest

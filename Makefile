# Allow specifying a custom Python path (e.g., inside Docker)
PYTHON_PATH ?= .venv/bin/python3
PIP_PATH ?= $(PYTHON_PATH) -m pip
DOT_ENV ?= .env.local

export DOT_ENV

# Create virtual environment and install dependencies
deps:
	@if [ "$(PYTHON_PATH)" = ".venv/bin/python3" ]; then \
		python3 -m venv .venv; \
	fi
	$(PYTHON_PATH) -m ensurepip --upgrade
	$(PIP_PATH) install --upgrade pip
	$(PIP_PATH) install -r requirements.txt

# Install package in editable mode
install:
	$(PIP_PATH) install -e .

# Remove virtual environment and caches
clean:
	rm -rf .venv __pycache__ */__pycache__

# Activate virtual environment
venv:
	@echo "Run: source .venv/bin/activate"

start:
	$(PYTHON_PATH) -m uvicorn detections.api.app:app --reload --host 0.0.0.0 --port 8000

kafka-setup:
	$(PYTHON_PATH) detections/kafka/kafka_setup.py

start-producers:
	$(PYTHON_PATH) -m detections.start_producers

start_consumer:
	PYTHONPATH=. $(PYTHON_PATH) detections/start_consumer.py --strategy $(strategy)

unit-test:
	pytest
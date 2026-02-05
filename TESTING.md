# Testing Guide - System Integration Consumer

This document outlines how to run tests and generate coverage reports for the Python consumer application.

## Prerequisites

Ensure you have the virtual environment activated and dependencies installed:

```bash
# Recommended: Ensure dependencies are up to date
./venv/bin/python3 -m pip install -r requirements.txt
```

## Running Tests

### Run All Tests
Execute all unit and integration tests:
```bash
./venv/bin/python3 -m pytest
```

### Run with Verbose Output
To see individual test case results:
```bash
./venv/bin/python3 -m pytest -v
```

### Run Specific Test Files
```bash
# Run unit tests
./venv/bin/python3 -m pytest test_consumer.py

# Run integration tests
./venv/bin/python3 -m pytest test_integration.py
```

## Test Coverage

We use `pytest-cov` to track which parts of the code are exercised by the tests.

### Terminal Summary
To see a summary of coverage in the terminal:
```bash
./venv/bin/python3 -m pytest --cov=consumer --cov-report=term-missing
```

### HTML Report
To generate a detailed, visual HTML report:
```bash
./venv/bin/python3 -m pytest --cov=consumer --cov-report=html
```
After running this, open the `htmlcov/index.html` file in your browser to view the results.

## Test Components

- **`test_consumer.py`**: Unit tests for the core logic (Idempotency, Data Merging, Retry Logic).
- **`test_integration.py`**: Integration tests that mock RabbitMQ and REST API interactions to verify the full processing pipeline.

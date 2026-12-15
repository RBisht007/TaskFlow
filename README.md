# TaskFlow

TaskFlow is a modular distributed task and webhook processing platform.

## Status

Phase 1 is complete. The repository contains the Python environment, project configuration,
master instructions, development checklist, and liveness/readiness API foundation.

## Local setup

```powershell
py -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements-dev.txt
pytest
ruff check .
mypy src tests
uvicorn taskflow.main:app --reload
```

Copy `.env.example` to `.env` and adjust local credentials as the infrastructure phases are implemented.

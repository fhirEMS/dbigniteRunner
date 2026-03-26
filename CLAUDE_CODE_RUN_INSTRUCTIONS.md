# dbIgniteRunner Run Instructions (Claude Code + Windows/macOS/Linux)

This guide explains how to run this repository in:
- Claude Code
- macOS
- Linux
- Windows (PowerShell and Command Prompt)

It is written for the current project layout where:
- Input bundles are read from `samples/`
- Delta output is written to `data/silver/`
- Main entry point is `run_pipeline.py`

---

## 1. What This Package Does

Running `run_pipeline.py` performs this flow:
1. Parses FHIR bundle JSON files from `samples/`
2. Flattens resources into Arrow tables
3. Writes one Delta table per resource type under `data/silver/<resource_name>/`
4. Prints a summary of discovered silver tables

---

## 2. Prerequisites

## Required software
- Python 3.10+ (3.11 recommended)
- pip (usually bundled with Python)
- Internet access for initial dependency install

## Verify Python installation

### macOS / Linux
```bash
python3 --version
```

### Windows PowerShell
```powershell
py --version
```

### Windows Command Prompt
```cmd
py --version
```

If `py` is unavailable on Windows, try:
```cmd
python --version
```

---

## 3. Open the Project in Claude Code

1. Launch Claude Code.
2. Open this folder as the working directory:
   - `dbIgniteRunner`
3. Use Claude Code terminal commands in the project root.

You can also ask Claude Code to execute steps directly, for example:
- "Create a virtual environment and install dependencies from requirements.txt"
- "Run run_pipeline.py and show me the silver layer summary"

---

## 4. Environment Setup by OS

## macOS / Linux

From project root:
```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
pip install -r requirements.txt
```

## Windows PowerShell

From project root:
```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
```

If script execution is blocked, run once in PowerShell:
```powershell
Set-ExecutionPolicy -Scope CurrentUser -ExecutionPolicy RemoteSigned
```
Then activate again.

## Windows Command Prompt (cmd.exe)

From project root:
```cmd
py -m venv .venv
.venv\Scripts\activate.bat
python -m pip install --upgrade pip
pip install -r requirements.txt
```

---

## 5. Run the Pipeline

With virtual environment activated:

### All platforms
```bash
python run_pipeline.py
```

On some systems where `python` is not mapped:
```bash
python3 run_pipeline.py
```

Expected behavior:
- You should see parsing, flattening, and writing logs.
- You should see table directories in `data/silver/`.
- The script ends with `--- Silver Layer Summary ---` and row counts.

---

## 6. Validate Output

## A. Check generated Delta table folders

### macOS / Linux
```bash
ls data/silver
```

### Windows PowerShell
```powershell
Get-ChildItem data\silver
```

### Windows Command Prompt
```cmd
dir data\silver
```

You should see resource folders (for example `patient`, `encounter`, `observation`, etc.) and each table folder should contain `_delta_log/`.

## B. Optional: quick row-count check in Python

Run this from project root:
```bash
python - <<'PY'
from ingest.delta_writer import list_silver_tables
for line in list_silver_tables("data/silver"):
    print(line)
PY
```

On Windows Command Prompt, if heredoc is inconvenient, run:
```cmd
python -c "from ingest.delta_writer import list_silver_tables; [print(x) for x in list_silver_tables('data/silver')]"
```

---

## 7. Running Inside Claude Code (Recommended Workflow)

Use this sequence in Claude Code:

1. "Set up the Python environment for this repo and install dependencies."
2. "Run `python run_pipeline.py`."
3. "Show me which silver tables were created and their row counts."
4. "If it fails, diagnose and fix the issue, then rerun."

Claude Code can execute these steps and report exact output and errors.

---

## 8. Common Issues and Fixes

## `ModuleNotFoundError` for `deltalake`, `pyarrow`, `duckdb`, or `pandas`
Cause: dependencies not installed in the active environment.
Fix:
```bash
pip install -r requirements.txt
```

## `python: command not found`
Cause: Python not installed or wrong executable name in shell.
Fix:
- Use `python3` on macOS/Linux.
- Use `py` on Windows.

## Windows activation script blocked
Cause: PowerShell execution policy.
Fix:
```powershell
Set-ExecutionPolicy -Scope CurrentUser -ExecutionPolicy RemoteSigned
```

## No resources found
Cause: missing or invalid bundle JSON in `samples/`.
Fix:
- Confirm `.json` files exist in `samples/`.
- Confirm each file has top-level `"resourceType": "Bundle"`.

## Permission/path problems
Cause: running from wrong directory.
Fix:
- `cd` to project root (`dbIgniteRunner`) before running commands.

---

## 9. Clean Re-Run (Optional)

If you want a fresh silver output, remove existing silver tables first.

### macOS / Linux
```bash
rm -rf data/silver/*
python run_pipeline.py
```

### Windows PowerShell
```powershell
Remove-Item data\silver\* -Recurse -Force
python run_pipeline.py
```

### Windows Command Prompt
```cmd
rmdir /s /q data\silver
mkdir data\silver
python run_pipeline.py
```

---

## 10. Minimal Quick Start

If you want only the essentials:

### macOS / Linux
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python run_pipeline.py
```

### Windows PowerShell
```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
python run_pipeline.py
```

### Windows Command Prompt
```cmd
py -m venv .venv
.venv\Scripts\activate.bat
pip install -r requirements.txt
python run_pipeline.py
```

# Continuous integration (CI)

Plain notes on the GitHub Actions checks for this repo.

## What CI is

CI is an automatic checklist that runs on GitHub when I open or update a pull request, and when code lands on `main`. It installs the same tools I use locally and fails the PR if those checks fail. That catches broken imports and basic bugs before I deploy anything to Databricks.

This PR only runs **lint** and **unit tests**. Running `databricks bundle validate` in CI is a later step: it needs a Databricks workspace token stored as a GitHub secret, which I have not added yet.

## What each check catches

| Check | Tool | What it is for |
| --- | --- | --- |
| Style / obvious bugs | `ruff check .` | Unused imports, undefined names, simple mistakes |
| Behaviour | `pytest -q` | Helpers and bronze DataFrame transforms still do what I expect |

The pytest job uses a local PySpark session, so the workflow also installs **Java 17**.

## Python / Spark versions

`requirements-dev.txt` pins:

- **pytest** and **ruff** for local and CI tooling
- **pyspark 3.5.5** for local DataFrame tests

Why 3.5.x: it matches the Spark 3.5 line used by Databricks Runtime 15.4 / 16.4 LTS. Serverless is moving toward Spark 4.x, but these bronze transforms only use stable DataFrame APIs that exist in 3.5, and 3.5.x is simpler to install in GitHub Actions.

## Run the same checks locally

Use **Python 3.11+**. Databricks serverless and this repo's CI both use 3.11, and some helpers use `zip(..., strict=True)`, which needs 3.10+.

```bash
python3.11 -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\activate
python --version            # should show 3.11.x
pip install -r requirements-dev.txt

# Needs a JDK 17 on your PATH for the Spark tests
ruff check .
python -m pytest -q
```

### If local pytest fails with a Python mismatch

If you see `PYTHON_VERSION_MISMATCH`, or an error like `zip() takes no keyword arguments`, the virtualenv is running an older Python (for example 3.9) while the code expects 3.11. Delete `.venv` and recreate it with 3.11:

```bash
rm -rf .venv
python3.11 -m venv .venv
source .venv/bin/activate
python --version
pip install -r requirements-dev.txt
python -m pytest -q
```

`tests/conftest.py` sets `PYSPARK_PYTHON` to the same interpreter that is running pytest, so Spark workers stay in sync with the driver once the venv itself is 3.11.

## Workflow file

See `.github/workflows/ci.yml`. Each step has a short comment explaining what it does.

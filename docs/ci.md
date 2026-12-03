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

```bash
python -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements-dev.txt

# Needs a JDK 17 on your PATH for the Spark tests
ruff check .
pytest -q
```

## Workflow file

See `.github/workflows/ci.yml`. Each step has a short comment explaining what it does.

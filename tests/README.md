Unit tests for pure helpers and local Spark bronze/silver transforms.

```bash
pip install -r requirements-dev.txt
ruff check .
pytest -q
```

`pythonpath` in `pyproject.toml` points at `src/pipelines` so tests can `import utilities...` without sys.path hacks. Spark tests need Java 17.

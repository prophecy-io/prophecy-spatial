# Tests

Macro tests render `macros/*.sql` with plain jinja2 (dbt stand-ins in `macro_harness.py`) and run the SQL on local Spark with ANSI mode on.

Requirements: Java 17 (Spark 3.5 does not run on newer JDKs).

```
pip install -r tests/requirements.txt
pytest tests
```

`ComponentBuilderPython` is served by Prophecy's index:
`--extra-index-url https://prophecyio.jfrog.io/artifactory/api/pypi/pypi-local/simple`

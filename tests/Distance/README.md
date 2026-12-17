# Distance gem tests

- `test_gem.py`: Python tests for `gems/Distance.py` (validate, onChange, apply, loadProperties). They need the Prophecy component builder SDK (`prophecy.cb`) and `pytest`.
- `test_sql.py`: renders `macros/Distance.sql` with plain Jinja and runs it on local Spark (ANSI mode). Skipped when `pyspark` is missing; needs Java 17.

Run from the repository root:

    python -m pytest tests/Distance -v

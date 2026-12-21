# Unit tests (fast ones always; Spark tests only if pyspark and Java are installed).
$env:PYTHONPATH = "src"
.\.venv\Scripts\python.exe -m pip install -r requirements-dev.txt
.\.venv\Scripts\python.exe -m pytest -q tests --ignore=tests/test_spark.py

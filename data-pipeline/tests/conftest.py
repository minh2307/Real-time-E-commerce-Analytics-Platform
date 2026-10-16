import os
import sys

# Ensure PySpark worker and driver use the exact same Python interpreter as the test runner
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

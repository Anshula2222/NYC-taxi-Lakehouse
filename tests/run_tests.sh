#!/bin/bash
# Runs pytest inside the Spark container (Python 3.8 + PySpark 3.5.3).
export HOME=/tmp
export PYTHONPATH=/opt/spark/python:$(ls /opt/spark/python/lib/py4j-*.zip)
python3 -m pip install -q --user pytest 2>/dev/null
cd /opt && python3 -m pytest tests -q -p no:cacheprovider

# Airflow image with the fuel-ingestion package installed.
# Extending the official image is the approach recommended by the Airflow docs;
# apache-airflow is pinned to the base version so pip never upgrades or downgrades it.
FROM apache/airflow:3.4.1

COPY --chown=airflow:0 pyproject.toml README.md LICENSE /opt/fuel-ingestion/
COPY --chown=airflow:0 src /opt/fuel-ingestion/src

RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" /opt/fuel-ingestion

FROM apache/airflow:3.4.1-python3.12
# dbt gets its own environment, so its libraries can't clash with Airflow's.
RUN python -m venv /home/airflow/dbt-venv \
 && /home/airflow/dbt-venv/bin/pip install --no-cache-dir dbt-core==1.12.8 dbt-postgres==1.11.0
COPY --chown=airflow:root airflow/dags /opt/airflow/dags
COPY --chown=airflow:root dbt /opt/airflow/dbt
CMD ["standalone"]

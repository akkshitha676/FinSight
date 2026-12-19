FROM astrocrpublic.azurecr.io/runtime:3.4-2
ENV PYTHONPATH=/usr/local/airflow/include \
    FINSIGHT_WORKDIR=/usr/local/airflow/include/state \
    FINSIGHT_WAREHOUSE=local \
    AIRFLOW__CORE__LOAD_EXAMPLES=False \
    AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION=True

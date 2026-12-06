FROM apache/airflow:3.4.0-python3.11

USER root
RUN python -m venv /opt/marketsim \
    && mkdir -p /work/M2/data /work/M2/output \
    && chown -R airflow:0 /opt/marketsim /work
COPY --chown=airflow:0 M2/requirements.txt /tmp/marketsim-requirements.txt

USER airflow
RUN PIP_USER=false /opt/marketsim/bin/python -m pip install --no-cache-dir -r /tmp/marketsim-requirements.txt \
    && /opt/marketsim/bin/python -m pip check

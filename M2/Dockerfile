# The M2 workbench: Python 3.11 with exactly the packages of requirements.txt, plus JupyterLab.
# All of M2's Python runs here (decision M2-T1-8): inside a Linux container, the compiled parts of
# psycopg and confluent-kafka load on every laptop, whatever its Windows security settings.
# The code is not copied in: docker-compose.yml connects the whole repository at /work, so every
# edit is live and M1's raw data and module are where M2 expects them.
FROM python:3.11-slim
COPY requirements.txt requirements-workbench.txt /tmp/
RUN pip install --no-cache-dir -r /tmp/requirements.txt -r /tmp/requirements-workbench.txt
WORKDIR /work/M2

# The -python3.12 tag, because the plain 3.3.2 tag ships Python 3.13 (ADR 0007, F5 and I1).
FROM apache/airflow:3.3.2-python3.12@sha256:9df9c8be4096b9cc626bd7cb1f2b8c712eef66c59c615f8c7e6200871ca10bd1

USER root
RUN mkdir /opt/energy-lakehouse && chown airflow:0 /opt/energy-lakehouse
USER airflow
WORKDIR /opt/energy-lakehouse

# Our lower bounds sit above Airflow's constraints, so the package gets its own environment built
# from uv.lock and Airflow's environment stays as shipped (ADR 0007, decision 2).
ENV UV_PROJECT_ENVIRONMENT=/opt/energy-lakehouse/venv \
    UV_PYTHON_DOWNLOADS=never

# Dependencies first, so a change in src/ rebuilds only the last layers.
COPY --chown=airflow:0 pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --no-install-project

# README.md is the project's readme in pyproject.toml, which the build backend reads.
COPY --chown=airflow:0 README.md ./
COPY --chown=airflow:0 src/ src/
# Containers run as the host uid with gid 0, not as airflow, and COPY keeps host modes like 600.
RUN chmod -R g+rX src
RUN uv sync --locked --no-dev \
    && venv/bin/python -c "import energy_lakehouse.ingestion"

# Airflow's timetables and our package each resolve the zone in their own interpreter, so a broken
# tz database fails the build, not a run (ADR 0007, decision 6).
COPY --chown=airflow:0 airflow/check_timezone.py /tmp/check_timezone.py
RUN python /tmp/check_timezone.py \
    && venv/bin/python /tmp/check_timezone.py \
    && rm /tmp/check_timezone.py

WORKDIR /opt/airflow

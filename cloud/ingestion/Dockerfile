# Fleet State Manager  —  cloud service  [US3]
# Build from the repo root:
#   docker build -f cloud/ingestion/Dockerfile -t aeroquanta/fleet-state-manager:0.4.0 .
FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

# Dependencies first, so code changes don't reinstall them.
COPY deploy/docker/requirements-cloud.txt /tmp/requirements.txt
RUN pip install -r /tmp/requirements.txt

COPY common/ common/
COPY schemas/ schemas/
COPY cloud/__init__.py cloud/__init__.py
COPY cloud/ingestion/ cloud/ingestion/

RUN useradd --uid 10001 --no-create-home app
USER app

# Settings come from the environment: KAFKA_BOOTSTRAP, PG_DSN, TOPIC_* (see common/config.py).
ENTRYPOINT ["python", "-m", "cloud.ingestion.fleet_state_manager"]

# AeroQuanta Control Center  —  operator UI (cloud tier)
# Build from the repo root:
#   docker build -f ui/Dockerfile -t aeroquanta/control-center:0.3.0 .
FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    UI_PORT=8000

WORKDIR /app

COPY deploy/docker/requirements-ui.txt /tmp/requirements.txt
RUN pip install -r /tmp/requirements.txt

COPY common/ common/
COPY optimization/ optimization/
COPY ui/ ui/

RUN useradd --uid 10001 --no-create-home app
USER app

EXPOSE 8000
# Settings from the environment: PG_DSN (see common/config.py), UI_PORT.
ENTRYPOINT ["python", "-m", "ui.server"]

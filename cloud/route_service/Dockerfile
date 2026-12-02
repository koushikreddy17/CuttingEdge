# Route & Schedule Service  —  gRPC command and control + dynamic re-routing  [US7, US8]
# Build from the repo root:
#   docker build -f cloud/route_service/Dockerfile -t aeroquanta/route-service:0.4.0 .
FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

COPY deploy/docker/requirements-route.txt /tmp/requirements.txt
RUN pip install -r /tmp/requirements.txt

COPY common/ common/
COPY optimization/ optimization/
COPY cloud/__init__.py cloud/__init__.py
COPY cloud/route_service/ cloud/route_service/

RUN useradd --uid 10001 --no-create-home app
USER app

EXPOSE 50051
# Settings from the environment: PG_DSN, ROUTE_SERVICE_PORT, AUTO_REPLAN, REPLAN_INTERVAL_S, PLAN_BATCH.
ENTRYPOINT ["python", "-m", "cloud.route_service.server"]

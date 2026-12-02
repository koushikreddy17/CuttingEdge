# Simulated drone fleet  —  edge node  [US3]
# Build from the repo root:
#   docker build -f edge/drone_node/Dockerfile -t aeroquanta/drone-sim:0.4.0 .
FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

COPY deploy/docker/requirements-edge.txt /tmp/requirements.txt
RUN pip install -r /tmp/requirements.txt

COPY common/ common/
COPY schemas/ schemas/
COPY edge/__init__.py edge/__init__.py
COPY edge/drone_node/ edge/drone_node/

RUN useradd --uid 10001 --no-create-home app
USER app

# Extra arguments are appended, e.g. `docker run ... --drones 20 --first-id auto`.
ENTRYPOINT ["python", "-m", "edge.drone_node.fake_drone"]

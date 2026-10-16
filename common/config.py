"""Shared settings. Override any of these with environment variables."""

import os

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
PG_DSN = os.getenv("PG_DSN", "postgresql://aeroquanta:aeroquanta@localhost:5432/aeroquanta")

# Kafka topics (created by the kafka-init service in deploy/docker-compose.yml)
TOPIC_TELEMETRY = os.getenv("TOPIC_TELEMETRY", "drone.telemetry")
TOPIC_EVENTS = os.getenv("TOPIC_EVENTS", "drone.events")
TOPIC_VERTIPORT = os.getenv("TOPIC_VERTIPORT", "vertiport.status")  # used by US2

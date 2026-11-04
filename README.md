<h1>Cutting Edge - Group 4</h1>

<h2>Project</h2>

<h3>
Quantum-Assisted Dynamic Routing and Scheduling for AAM Traffic Management.
</h3>
<p>AeroQuanta is a Cloud–Edge–Quantum framework for dynamically optimizing AAM vehicle routing and scheduling under changing traffic and operational conditions.</p>

<h2>Team</h2>

<table>
  <tr>
    <th>Name</th>
    <th>Role</th>
  </tr>
  <tr>
    <td>Koushik Reddy Sudireddy</td>
    <td>Cloud &amp; Edge Infrastructure Lead</td>
  </tr>
  <tr>
    <td>Pavan Krishna Yarlagadda</td>
    <td>Quantum Algorithms &amp; Graph Optimization Lead</td>
  </tr>
</table>

<h2>Trello Board</h2>

<p>
<a href="https://trello.com/b/xNjMihHZ/cuttingedge4">
Trello - Cutting Edge 4
</a>
</p>

## How it works

Edge nodes (drones, vertiports, weather and no-fly-zone services) stream state to the cloud over Kafka. The cloud keeps fleet and airspace state, runs quantum (QAOA / annealing) and classical optimizers, and sends routing and slot decisions back over gRPC.

## Repository layout

```
common/          shared config, schema validation helpers, vertiport locations (vertiports.py)
schemas/         JSON message schemas (telemetry, events)
edge/            drone_node (fake drone publisher), vertiport_node (fake vertiports), other_services
cloud/           ingestion (Fleet State Manager), fleet_coordination, route_schedule
optimization/    quantum/, classical/, QUBO formulations
proto/           gRPC .proto definitions
simulation/      traffic & scenario generator
deploy/          docker-compose.yml (Kafka, topic setup, Postgres)
tests/           unit tests + US1 / US2 end-to-end tests
evaluation/      benchmark results and plots
```

## Setup (macOS, once)

You need **Python 3.11+**, **Docker Desktop** (open and running), and **Git**.

```bash
cd CuttingEdge
python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
pytest                      # 14 unit tests, no Kafka/DB needed
```

> Run every command from the **repo root**, with the venv activated (`source .venv/bin/activate`).
> Scripts are started with `python -m ...` so the shared `common/` package is importable.

## Run the US1 pipeline

**1. Start Kafka, create topics, start Postgres**

```bash
docker compose -f deploy/docker-compose.yml up -d
docker compose -f deploy/docker-compose.yml ps -a
```

`kafka` and `postgres` should show *healthy*; `kafka-init` should show *Exited (0)*. To see the topics it created:

```bash
docker logs aeroquanta-kafka-init      # drone.telemetry, drone.events, vertiport.status
```

**2. Terminal 1 — Fleet State Manager (Kafka → Postgres)**

```bash
python -m cloud.ingestion.fleet_state_manager
```

**3. Terminal 2 — 10 simulated drones**

```bash
python -m edge.drone_node.fake_drone --drones 10
```

Terminal 1 prints a summary every 5 s and each event (obstacle detected, low battery, emergency) as it arrives. Look at the data:

```bash
docker exec -it aeroquanta-postgres psql -U aeroquanta -c "SELECT drone_id, status, battery_pct, lat, lon FROM fleet_state ORDER BY drone_id;"
docker exec -it aeroquanta-postgres psql -U aeroquanta -c "SELECT ts, source_id, event_type, severity FROM events ORDER BY ts DESC LIMIT 10;"
```

**4. End-to-end test (10 drones)**

Stop the fake drones in Terminal 2 (`Ctrl+C`), keep the Fleet State Manager running, then:

```bash
python -m tests.e2e_test
```

It streams 10 drones for 30 s and checks that every drone is tracked, no telemetry was lost, and p95 latency (drone timestamp → stored in Postgres) is under 500 ms. Results are saved to `evaluation/results/` for US9. Try bigger loads too:

```bash
python -m tests.e2e_test --drones 50 --duration 60 --interval 0.5
```

**5. Shut down**

```bash
docker compose -f deploy/docker-compose.yml down       # keeps data
docker compose -f deploy/docker-compose.yml down -v    # also wipes the database
```

## Run the US2 pipeline (vertiport slot status)

Needs the stack from US1 step 1 (Kafka + Postgres). **Restart the Fleet State Manager** if it was already running, so it subscribes to `vertiport.status` and creates the new tables.

**1. Terminal 1 — Fleet State Manager** (same as US1)

```
python -m cloud.ingestion.fleet_state_manager
```

**2. Terminal 2 — 5 simulated vertiports**

```
python -m edge.vertiport_node.fake_vertiport
```

The 5 vertiports (locations and pad counts in `common/vertiports.py`, the same places the fake drones fly to) each simulate their pads, a local landing queue and a rolling 5-minute slot table (30 s windows), and publishes a snapshot every 2 s. Pad blockages are also published as `PAD_STATUS_CHANGED` / `LANDING_ZONE_BLOCKED` events on `drone.events`. Look at the data:

```
docker exec -it aeroquanta-postgres psql -U aeroquanta -c "SELECT vertiport_id, status, pads_available, pads_total, queue_length FROM vertiport_state ORDER BY vertiport_id;"
docker exec -it aeroquanta-postgres psql -U aeroquanta -c "SELECT slot_id, start_ts, state, purpose, reserved_by FROM vertiport_slots WHERE vertiport_id='VP-CENTRAL' ORDER BY start_ts, pad_id LIMIT 12;"
docker exec -it aeroquanta-postgres psql -U aeroquanta -c "SELECT vertiport_id, count(*) FILTER (WHERE state='AVAILABLE') AS open_slots FROM vertiport_slots WHERE start_ts > now() GROUP BY 1;"
docker exec -it aeroquanta-postgres psql -U aeroquanta -c "SELECT ts, source_id, event_type, severity, details FROM events WHERE source_type='VERTIPORT' ORDER BY ts DESC LIMIT 10;"
```

**3. End-to-end test**

Stop the fake vertiports (`Ctrl+C`), keep the Fleet State Manager running, then:

```
python -m tests.e2e_vertiport_test
```

It streams all 5 vertiports for 30 s and checks that every vertiport is tracked, no snapshot was lost, the slot table holds exactly `pads x 10` current slots per vertiport, `pads_available` matches the stored pad states, and p95 latency (snapshot timestamp → stored in Postgres) is under 500 ms. Results are saved to `evaluation/results/` for US9.

## Message schemas

| Topic | Schema | Key | Producer |
|---|---|---|---|
| `drone.telemetry` | `schemas/telemetry.schema.json` | `drone_id` | drone edge node (every tick) |
| `drone.events` | `schemas/event.schema.json` | `source_id` | any edge node (obstacles, low battery, emergencies, weather, no-fly zones) |
| `vertiport.status` | `schemas/vertiport_status.schema.json` | `vertiport_id` | vertiport edge node (snapshot of pads, queue and next 5 min of slots, every 2 s) |

Both the publisher and the Fleet State Manager validate every message. Invalid messages are logged and skipped. Duplicate events (same `event_id`) are ignored.

## Database tables

| Table | Contents |
|---|---|
| `telemetry` | every telemetry message, plus `ingested_at` for latency measurement |
| `fleet_state` | latest state per drone (older, out-of-order messages never overwrite newer state) |
| `events` | every edge event, with event-specific `details` as JSONB |
| `vertiport_status` | every vertiport snapshot (summary columns), plus `ingested_at` for latency |
| `vertiport_state` | latest snapshot per vertiport: status, free pads, queue, pad states (JSONB) |
| `vertiport_slots` | current bookable slots, one row per pad per 30 s window; stable `slot_id`, past windows removed |

## Configuration

| Variable | Default |
|---|---|
| `KAFKA_BOOTSTRAP` | `localhost:9092` |
| `PG_DSN` | `postgresql://aeroquanta:aeroquanta@localhost:5432/aeroquanta` |
| `TOPIC_TELEMETRY` / `TOPIC_EVENTS` / `TOPIC_VERTIPORT` | `drone.telemetry` / `drone.events` / `vertiport.status` |

## Roadmap

- [x] **US0** – AAM research & planning
- [x] **US1** – Live telemetry streaming (repo + compose, schemas, Kafka topics, drone publisher, Fleet State Manager, 10-drone E2E test)
- [x] **US2** – Vertiport slot status (vertiport edge node, pad/slot/queue model, `vertiport.status` schema, cloud ingestion into 3 tables, E2E test)
- [ ] **US3** – Containerized & scalable deployment
- [ ] **US4** – Classical route optimizer
- [ ] **US5** – Quantum route optimizer
- [ ] **US6** – Onboard obstacle detection
- [ ] **US7** – Low-latency route delivery (gRPC)
- [ ] **US8** – Dynamic re-routing & priority
- [ ] **US9** – Performance evaluation

## Troubleshooting

- **`ModuleNotFoundError: No module named 'common'`** — run from the repo root with `python -m ...`, not `python path/to/file.py`.
- **Port 5432 already in use** — a local Postgres is running (e.g. Postgres.app or Homebrew). Stop it (`brew services stop postgresql`) or change the left side of `"5432:5432"` in the compose file and update `PG_DSN`.
- **`kafka-init` exited with an error** — run `docker compose -f deploy/docker-compose.yml up -d` again; topic creation is safe to repeat. You can also create topics by hand:
  `docker exec aeroquanta-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic drone.telemetry --partitions 6`
- **E2E test reports message loss** — make sure the Fleet State Manager is running *before* you start the test, and that no other fake drone script is publishing at the same time.
- **`confluent-kafka` fails to install** — `pip install --upgrade pip`, then retry.

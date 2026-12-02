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

```
 drones / vertiports ──Kafka──► Fleet State Manager ──► PostgreSQL ◄── Control Center (dashboard)
   (edge simulators)                                        │                │ gRPC (status, re-plan)
          ▲                                                 ▼                ▼
          └──────────── gRPC: route commands / slot bookings ◄── Route & Schedule Service
                         (acks, accepted / cancelled / landed)    hybrid optimizer: QAOA (Qiskit Aer)
                                                                  with classical fallback (genetic)
                                                     IBM Quantum (real QPUs) ◄── Quantum hardware tab
```

Edge nodes stream their state to the cloud over **Kafka** (high volume, edge → cloud). The cloud keeps the fleet,
vertiport and slot state in **PostgreSQL**. The **route & schedule service** finds drones that need a route, runs the
**hybrid optimizer** for a few at a time (QAOA when the problem fits the qubit budget, the genetic algorithm otherwise)
and sends the decisions back over **gRPC** (low latency, cloud → edge): a route command to the drone and a slot booking
to the vertiport. Drones fly the command and report back; vertiports accept, reject or cancel bookings. When a pad is
blocked, a drone misses its window or declares an emergency, the drone is **re-routed** automatically. Everything runs
in Docker containers on **Kubernetes**; the **Control Center** shows it live, compares the solvers, runs QAOA on real
**IBM quantum hardware** and reports the evaluation.

## Repository layout

```
common/          shared config, schema validation helpers, vertiport locations (vertiports.py)
schemas/         JSON message schemas (telemetry, events, vertiport status)
edge/            drone_node (fake drone publisher), vertiport_node (fake vertiports), other_services
                 each service folder has its own Dockerfile
cloud/           ingestion (Fleet State Manager), route_service (gRPC route & schedule service, re-routing)
optimization/    route + slot optimizer: problem model, classical/ (greedy, genetic), quantum/ (QUBO, QAOA), hybrid fallback
proto/           gRPC contract (aeroquanta.proto) + generate.sh; generated code lives in common/rpc/
simulation/      traffic & scenario generator
deploy/          docker-compose.yml (local dev), k8s/ (Kubernetes manifests), build-images.sh, docker/ (image requirements)
ui/              Control Center: live map + gRPC routing, optimizer lab, quantum hardware (IBM), evaluation
tests/           unit tests (incl. Dockerfile/manifest/UI API checks), US1 / US2 end-to-end tests, closed-loop test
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
python -m pytest            # 88 tests, no Kafka/IBM account needed (~30 s; one route-service test also uses PostgreSQL if it is running)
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

## Run on Kubernetes (US3)

Every service has its own Dockerfile and runs on Kubernetes, with Kafka and PostgreSQL alongside:

| Workload | Kind | Tier | Image | Scale |
|---|---|---|---|---|
| `kafka` (+ `kafka-topics` Job) | Deployment | cloud | `apache/kafka:3.9.0` | 1 (single broker) |
| `postgres` | Deployment + 1 Gi volume | cloud | `postgres:16` | 1 |
| `fleet-state-manager` | Deployment | cloud | `aeroquanta/fleet-state-manager` (`cloud/ingestion/Dockerfile`) | **yes**, up to 6 useful |
| `drone-sim` | StatefulSet | edge | `aeroquanta/drone-sim` (`edge/drone_node/Dockerfile`) | **yes**, 10 drones per replica |
| `vertiport-sim` | Deployment | edge | `aeroquanta/vertiport-sim` (`edge/vertiport_node/Dockerfile`) | 1 (the 5 vertiports are fixed places) |
| `route-service` | Deployment + gRPC Service (NodePort 30051) | cloud | `aeroquanta/route-service` (`cloud/route_service/Dockerfile`) | 1 (owns the command streams) |
| `control-center` | Deployment + NodePort 30080 | cloud | `aeroquanta/control-center` (`ui/Dockerfile`) | 1 |

Everything lives in the `aeroquanta` namespace.

**1. Turn on Kubernetes (once).** Docker Desktop → Settings → **Kubernetes** → *Enable Kubernetes* → choose **kubeadm** → *Apply*. Wait for the green "Kubernetes running" light. Also give Docker at least **8 GB** of memory (Settings → Resources) if you can (6 GB works; the Quantum hardware tab's noisy device models need the extra room). Check:

```bash
kubectl config use-context docker-desktop
kubectl get nodes          # one node, STATUS Ready
```

**2. Free memory and ports.** Stop the docker-compose stack if it is running: `docker compose -f deploy/docker-compose.yml down`

**3. Build the images**

```bash
./deploy/build-images.sh   # builds aeroquanta/fleet-state-manager, route-service, drone-sim, vertiport-sim, control-center :0.4.0
```

With Docker Desktop (kubeadm) the cluster uses these local images directly; nothing is pushed anywhere.

**3b. Optional: connect IBM Quantum (real QPUs).** Get an API key at https://quantum.cloud.ibm.com (free Open Plan), then:

```bash
kubectl create namespace aeroquanta --dry-run=client -o yaml | kubectl apply -f -
kubectl -n aeroquanta create secret generic ibm-quantum --from-literal=IBM_QUANTUM_TOKEN='<your API key>'
# only if your account has several instances:  --from-literal=IBM_QUANTUM_INSTANCE='<instance CRN or name>'
```

Without the secret everything else works; the Quantum hardware tab then offers the ideal simulator and the noisy IBM device models.

**4. Deploy everything**

```bash
kubectl apply -k deploy/k8s
kubectl -n aeroquanta get pods -w     # Ctrl+C once all are Running and kafka-topics is Completed (~1-2 min)
```

A few restarts of `fleet-state-manager` while Kafka and Postgres start up are normal.

**5. Check it works**

```bash
kubectl -n aeroquanta logs deploy/fleet-state-manager -f        # "stored ... telemetry ... drones tracked: 10, vertiports tracked: 5"
kubectl -n aeroquanta exec deploy/postgres -- psql -U aeroquanta -c "SELECT count(*) AS active_drones FROM fleet_state WHERE updated_at > now() - interval '10 seconds';"
```

**6. Scale with `kubectl scale`**

```bash
# More drones: each replica adds 10 (drone-sim-1 -> drone-1001..1010, drone-sim-2 -> drone-2001..2010)
kubectl -n aeroquanta scale statefulset drone-sim --replicas=3
# rerun the active_drones query from step 5 after ~10 s -> 30

# More Fleet State Manager replicas: Kafka splits the topic partitions between them
kubectl -n aeroquanta scale deployment fleet-state-manager --replicas=3
kubectl -n aeroquanta get pods -l app=fleet-state-manager
kubectl -n aeroquanta logs -l app=fleet-state-manager --prefix --tail=100 | grep "assigned partitions"
# each pod lists a different share, e.g. drone.events [0,1] drone.telemetry [0,1] vertiport.status [0,1]

# Back down
kubectl -n aeroquanta scale statefulset drone-sim --replicas=1
kubectl -n aeroquanta scale deployment fleet-state-manager --replicas=1
```

Every topic has 6 partitions in the cluster, so a 7th Fleet State Manager replica would sit idle.

**7. Run the end-to-end tests against the cluster** (from your Mac, through the NodePorts on localhost:30092 and localhost:30432)

```bash
export KAFKA_BOOTSTRAP=localhost:30092 PG_DSN=postgresql://aeroquanta:aeroquanta@localhost:30432/aeroquanta
python -m tests.e2e_test                                   # test drones are drone-90001.., no clash with drone-sim
kubectl -n aeroquanta scale deployment vertiport-sim --replicas=0   # the vertiport test publishes the same 5 vertiports
python -m tests.e2e_vertiport_test
kubectl -n aeroquanta scale deployment vertiport-sim --replicas=1
unset KAFKA_BOOTSTRAP PG_DSN
```

**8. Update or remove**

```bash
./deploy/build-images.sh && kubectl -n aeroquanta rollout restart deployment/fleet-state-manager deployment/vertiport-sim statefulset/drone-sim   # after code changes
kubectl delete -k deploy/k8s     # removes everything, including the database volume
```

Kafka keeps its data on an emptyDir, so a Kafka pod restart starts with empty topics (services recreate them automatically, with 6 partitions each). Durable state is in Postgres.

## Route and slot optimizer (US4, US5)

Gives each drone a landing slot (vertiport, pad, 30 s window) and a route to it, with no two drones in the same slot and no two routes closer than 150 m on the same altitude layer.

**The model** (`optimization/problem.py`). Each candidate *option* is a drone + slot + altitude layer (60 / 90 / 120 m). A drone flies straight to the vertiport; if it would arrive before its window it holds first. An option is feasible if the drone reaches the window in time and lands with at least 10 % battery (5 % per km). Cost = priority × arrival time, + 120 s for landing somewhere other than the drone's preferred vertiport, + 5 s per higher layer. Emergency drones have priority 5 and low-battery drones 3. Two options conflict if they share a slot, or are on the same layer and the drones come within 150 m while both airborne (exact closest-approach calculation). `validate()` re-checks any plan from scratch.

| Solver | File | How it works | Use |
|---|---|---|---|
| Greedy | `classical/greedy.py` | Most urgent drone first, cheapest option that conflicts with nobody already planned | Milliseconds, any fleet size |
| Genetic | `classical/genetic.py` | Population evolved from the greedy plan; every candidate is repaired to be conflict-free | Default classical solver and the fallback; never worse than greedy |
| QAOA | `quantum/qubo.py`, `quantum/qaoa.py` | QUBO with one variable per option (3 per drone), solved by QAOA (p = 2) on Qiskit Aer, angles tuned by COBYLA on CVaR | Fleets up to 6 drones (18 qubits) |
| Hybrid | `hybrid.py` | QAOA first; genetic if QAOA is too large, fails, finds no valid plan, fails validation, or passes its time limit (30 s) | What the system calls |

**The QUBO.** x[d,o] = 1 if drone d takes option o. Energy = route cost + A·Σ_d(1 − Σ_o x[d,o])² + B·Σ_conflicts x·x'. Costs are scaled so a whole plan costs at most 1 and A = B = 1.5, which guarantees every invalid assignment has higher energy than every valid one; brute force confirms the QUBO minimum is the cheapest valid plan.

**Try it**

```bash
python -m optimization.run --drones 4 --clustered          # hybrid: QAOA on 12 qubits
python -m optimization.run --drones 40                      # too big for QAOA -> genetic, reason printed
python -m optimization.run --drones 6 --clustered --timeout 0.5   # QAOA times out -> genetic
python -m optimization.run --drones 4 --solver greedy       # or genetic / qaoa
python -m optimization.run --source db --max-drones 5       # live fleet from PostgreSQL (pipeline running)
python -m optimization.benchmark                            # greedy vs genetic vs QAOA vs exact optimum, CSV for US9
```

`--source db` reads `fleet_state` (drones updated in the last 30 s), `vertiport_state` and `vertiport_slots`. Published slots cover 5 minutes; later windows are assumed free for pads not currently blocked. Against the Kubernetes cluster, set `PG_DSN=postgresql://aeroquanta:aeroquanta@localhost:30432/aeroquanta` first. Every plan is saved as JSON in `evaluation/results/`.

**Benchmark (clustered fleets, 3 trials each, dev workspace):** QAOA matched the exact QUBO optimum in 15/15 runs for 2–6 drones, taking 0.3–5.2 s against ≤ 0.01 s for greedy. The genetic algorithm matched or beat greedy everywhere (by up to 8.6 % at 25 drones) and finished within its 2 s budget at 50 drones.

**Limits.** QAOA sees only 3 options per drone (so the genetic algorithm, which searches all options, can find cheaper plans) and slows quickly past 18 qubits. Drones are assumed to start at least 150 m apart or already vertically separated; more than 3 drones within 150 m of each other can't all be planned on 3 layers and are reported unassigned with the reason.

## Control Center UI

A web page for watching and demoing the whole system. Four tabs: **Live operations** (now with the gRPC route
service card: automatic re-routing switch, *Re-plan all & dispatch*, connected nodes, command round trip, latest
commands; dispatched routes on the map; bookings made over gRPC outlined on the slot board; Kafka vs gRPC latency
chart), **Optimizer lab**, **Quantum hardware** and **Evaluation** (both described above). The two original tabs:

**Live operations** — reads the live PostgreSQL tables every second.
- Map of Denton: every drone (colour = status, click for battery/altitude/destination), trails, optional 150 m separation rings, and the 5 vertiports with free pads and queue length (colour = open / degraded / closed).
- **What-if planning → Plan now**: runs the optimizer on the live fleet without sending anything. *Hybrid* shows which solver produced the plan and, if the classical side took over, why. *Compare quantum vs classical* runs greedy, genetic and QAOA on the same fleet; pick which plan to draw. Routes are coloured by altitude layer, dashed when the drone holds first.
- Slot board: every pad's 30 s windows for the next 10 minutes (available / reserved / blocked / not yet published), with the optimizer's landings outlined.
- Event feed (obstacles, pad blockages, emergencies, low battery) and live charts of message rate and edge→cloud latency.

**Optimizer lab** — synthetic scenarios, no pipeline needed.
- Runs greedy, genetic, QAOA (Qiskit Aer) and the exact QUBO optimum on the same fleet; comparison table.
- Route replay: play the chosen plan over time; each drone carries a 75 m circle, so two touching circles on one layer would be a separation conflict (turns red).
- Schedule (Gantt): holding, flight (colour = altitude) and landing window per drone.
- Inside QAOA: qubits, circuit depth, two-qubit gates, evaluations, the convergence of the CVaR objective, and a histogram of measured answers (gold = exact optimum, green = valid plan, grey = breaks a constraint).

**Run it locally** (with the docker-compose stack and pipeline running, or with no data at all for the lab):

```bash
python -m ui.server             # open http://localhost:8000
```

To point it at the Kubernetes database instead: `PG_DSN=postgresql://aeroquanta:aeroquanta@localhost:30432/aeroquanta python -m ui.server`.

**Run it in Kubernetes**: `./deploy/build-images.sh && kubectl apply -k deploy/k8s`, then open **http://localhost:30080**.

The map background comes from CARTO/OpenStreetMap and needs internet; everything else (Leaflet, Chart.js) is bundled, so the page works offline apart from the base map.

## Route & schedule service: gRPC + dynamic re-routing (US7, US8)

`cloud/route_service/` is the cloud side of the decision loop. Kafka stays the edge → cloud stream; gRPC carries the
decisions cloud → edge and their acknowledgements. The contract is `proto/aeroquanta.proto`:

| RPC | Caller | What |
|---|---|---|
| `SubscribeCommands` (server stream) | drone node | one stream per simulator pod, for all its drones; receives `RouteCommand`s |
| `AckCommand` | drone node | `RECEIVED` (at once: measures the round trip), `COMPLETED` (landed on the slot), `MISSED` |
| `SubscribeBookings` (server stream) | vertiport node | receives `SlotBooking`s (book / cancel) for its vertiports |
| `ReportBooking` | vertiport node | `ACCEPTED`, `REJECTED` (pad blocked / taken), `CANCELLED` (pad blocked later), `COMPLETED` |
| `GetStatus`, `Replan`, `SetAutoReplan` | Control Center | status and round-trip times, re-plan now, automatic re-routing on/off |

**The loop (every 3 s, and immediately after a cancelled booking or a missed slot):**
1. Find drones that need a route: flying with no live assignment, booking rejected or cancelled, slot missed,
   command never acknowledged, or an emergency declared after it was planned.
2. Take the 4 most urgent (emergency > low battery > others). 4 drones × 3 options = 12 qubits, so **QAOA runs in the
   live loop**; routes already flying are passed to the optimizer as obstacles (150 m separation, their slots taken).
3. Run the hybrid optimizer (QAOA, fallback to genetic), validate the plan, store it (`route_plans`).
4. Send a `RouteCommand` (`ROUTE`, or `REROUTE` + a `CANCEL` for the old slot) to the drone and a `SlotBooking` to the
   vertiport; store each in `route_assignments` with its acknowledgement, round trip and booking status.

**At the edge (managed mode, on automatically when `ROUTE_SERVICE_ADDR` is set):** drones hold until their departure
time, climb to their altitude layer, fly at the speed that meets the planned arrival, hover until the window opens,
land and report `COMPLETED`. A drone with no slot hovers at its vertiport (fail-safe: lands after 60 s). Vertiports
accept bookings only for free windows, publish them as `RESERVED`, cancel them when a pad is blocked (the drone is then
re-routed) and stop simulating random arrivals — their queue now lists the booked inbound drones.

**Check it in Kubernetes**

```bash
kubectl -n aeroquanta logs deploy/route-service -f     # "plan ... 4/4 drones by qaoa (12 qubits) in 0.4 s"
kubectl -n aeroquanta logs statefulset/drone-sim | grep gRPC   # "gRPC connected, 7 drones on assigned routes"
kubectl -n aeroquanta exec deploy/postgres -- psql -U aeroquanta -c \
  "SELECT kind, status, booking_status, count(*), round(avg(rtt_ms)::numeric,1) AS avg_rtt_ms FROM route_assignments GROUP BY 1,2,3 ORDER BY 4 DESC;"
```

**Run it without Kubernetes** (docker-compose stack up, Fleet State Manager running):

```bash
python -m cloud.route_service.server                                      # gRPC on :50051
python -m edge.vertiport_node.fake_vertiport --route-service localhost:50051
python -m edge.drone_node.fake_drone --drones 10 --route-service localhost:50051
ROUTE_SERVICE_ADDR=localhost:50051 python -m ui.server                    # http://localhost:8000
```

**Closed-loop test** (needs only PostgreSQL; writes simulator messages straight to the tables, everything else is real):

```bash
python -m tests.closed_loop_test            # 10 drones, 5 min -> PASS + evaluation/results/closed_loop_*.json
```

It checks that every drone was routed and acknowledged, vertiports accepted the bookings, drones landed inside their
windows, every plan was valid, no two dispatched routes on one layer came closer than 150 m, and blocked pads led to
re-routes. To regenerate the gRPC code after editing the proto: `./proto/generate.sh`.

## Real quantum hardware: IBM Quantum

`optimization/quantum/ibm.py` runs the same QAOA circuit on a real IBM quantum processor through Qiskit Runtime
(`SamplerV2`, with dynamical decoupling). The angles are tuned on the Aer simulator first (free: ~60 circuit
evaluations), then the tuned circuit is sampled on the target, so one run costs only a few seconds of QPU time
(the free Open Plan gives 10 minutes per 28 days). Targets:

| Target | Where it runs |
|---|---|
| `aer` | Qiskit Aer, ideal (no noise) |
| `fake:FakeFez`, `fake:FakeTorino`, `fake:FakeBrisbane` | locally, with the noise model and connectivity of a real IBM device (no account needed) |
| `ibm` / `ibm:<name>` | the least busy real QPU / a named QPU (needs `IBM_QUANTUM_TOKEN`) |

**From the dashboard:** Quantum hardware tab → choose drones (2–6), target and shots → Run. The run shows the circuit
depth and two-qubit gates after mapping to the device, the share of shots that are valid plans, the probability of the
optimum, whether the best measured plan is the exact optimum, the QPU time used, and the measured histogram next to
the ideal one. Real jobs wait in IBM's queue (seconds to hours); the page polls them.

**From the terminal:**

```bash
python -m optimization.quantum.ibm --check                       # noisy FakeFez model, no account
export IBM_QUANTUM_TOKEN='<your API key>'                          # then, on real hardware:
python -m optimization.quantum.ibm --check --target ibm --drones 2
```

Expect noisy hardware to give far fewer valid samples than the simulator (deeper circuits after routing on the
device's connectivity); because every sample is decoded and the cheapest valid plan is kept, small problems still
find the optimum. This gap between simulator and hardware is part of the evaluation.

## Evaluation (US9)

The **Evaluation** tab and these scripts produce the comparison asked for in the proposal:

| Question | Where |
|---|---|
| Quantum vs classical: cost, solve time, optimum hits, where QAOA stops | Evaluation tab → *Run benchmark*, or `python -m optimization.benchmark` (CSV) |
| Kafka (edge → cloud) vs gRPC (cloud → edge) latency | Evaluation tab tiles, live latency chart; `route_assignments.rtt_ms` |
| Fleet throughput, on-time landings, re-routes, cancelled bookings, missed slots | Evaluation tab; `python -m tests.closed_loop_test` (JSON) |
| Quantum share of live plans and fallback reasons | Evaluation tab → *Optimizer runs in the live loop* |
| Simulator vs noisy model vs real QPU | Quantum hardware tab; `python -m optimization.quantum.ibm --check` |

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
| `route_plans` | every optimizer run of the route service: trigger, solver, qubits, fallback reason, time, cost, validity |
| `route_assignments` | every command sent over gRPC: drone → vertiport pad slot at an altitude, ack status and round trip, booking status |
| `quantum_jobs` | Quantum hardware runs (target, backend, transpiled circuit, measured results) |

## Configuration

| Variable | Default |
|---|---|
| `KAFKA_BOOTSTRAP` | `localhost:9092` |
| `PG_DSN` | `postgresql://aeroquanta:aeroquanta@localhost:5432/aeroquanta` |
| `TOPIC_TELEMETRY` / `TOPIC_EVENTS` / `TOPIC_VERTIPORT` | `drone.telemetry` / `drone.events` / `vertiport.status` |
| `ROUTE_SERVICE_ADDR` | unset for the simulators (fly on their own); `localhost:50051` for the Control Center; `route-service:50051` in Kubernetes |
| `AUTO_REPLAN`, `REPLAN_INTERVAL_S`, `PLAN_BATCH` | `1`, `3`, `4` (route service) |
| `QUANTUM_TIMEOUT_S`, `MAX_QUBITS` | `10`, `18` (route service's hybrid optimizer) |
| `IBM_QUANTUM_TOKEN`, `IBM_QUANTUM_INSTANCE` | unset (Control Center; from the optional `ibm-quantum` secret in Kubernetes) |

## Roadmap

- [x] **US0** – AAM research & planning
- [x] **US1** – Live telemetry streaming (repo + compose, schemas, Kafka topics, drone publisher, Fleet State Manager, 10-drone E2E test)
- [x] **US2** – Vertiport slot status (vertiport edge node, pad/slot/queue model, `vertiport.status` schema, cloud ingestion into 3 tables, E2E test)
- [x] **US3** – Containerized & scalable deployment (a Dockerfile per service, Kubernetes manifests, scalable Fleet State Manager and drone simulator)
- [x] **US4** – Classical route optimizer (greedy + genetic, conflict-free, automatic fallback)
- [x] **US5** – Quantum route optimizer (QUBO, QAOA on Qiskit Aer)
- [x] **Control Center UI** – live map, slot board, quantum vs classical, optimizer lab
- [ ] **US6** – Onboard obstacle detection
- [x] **US7** – Low-latency route delivery (gRPC route service, command and booking streams, acknowledgements, round-trip timing)
- [x] **US8** – Dynamic re-routing & priority (automatic re-planning on cancelled bookings, missed slots, emergencies; routes in flight kept clear)
- [x] **Real quantum hardware** – QAOA on IBM Quantum QPUs via Qiskit Runtime, noisy device models, dashboard tab
- [x] **US9** – Evaluation tab, benchmark, closed-loop test, simulator vs hardware runs

## Troubleshooting

- **`aeroquanta/...` pods in `ErrImagePull` / `ImagePullBackOff`** — the cluster can't see the images. Run `./deploy/build-images.sh`, and make sure Docker Desktop's Kubernetes uses **kubeadm** (Settings → Kubernetes): with kubeadm the cluster shares Docker's local images, with kind it does not.
- **A pod is `Pending`** — `kubectl -n aeroquanta describe pod <name>`; "Insufficient memory" means Docker Desktop needs more memory (Settings → Resources).
- **Kafka pod restarting** — `kubectl -n aeroquanta logs deploy/kafka --previous`. Give Docker more memory; the broker uses a 512 MB heap.
- **`kubectl: command not found`** — it comes with Docker Desktop once Kubernetes is enabled; open a new terminal after enabling it.
- **`ModuleNotFoundError: No module named 'common'`** — run from the repo root with `python -m ...`, not `python path/to/file.py`.
- **Port 5432 already in use** — a local Postgres is running (e.g. Postgres.app or Homebrew). Stop it (`brew services stop postgresql`) or change the left side of `"5432:5432"` in the compose file and update `PG_DSN`.
- **`kafka-init` exited with an error** — run `docker compose -f deploy/docker-compose.yml up -d` again; topic creation is safe to repeat. You can also create topics by hand:
  `docker exec aeroquanta-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic drone.telemetry --partitions 6`
- **gRPC pill says "offline"** — `kubectl -n aeroquanta get pods -l app=route-service` and its logs. The simulators keep flying on their own and reconnect by themselves when it is back.
- **Route service logs "database error"** right after deploying — Postgres or the Fleet State Manager tables are still starting; it retries every few seconds.
- **Quantum hardware tab: "could not connect to IBM Quantum"** — check the key (`kubectl -n aeroquanta get secret ibm-quantum`), recreate the secret if needed, then `kubectl -n aeroquanta rollout restart deployment/control-center`. Real jobs can wait in IBM's queue for a long time; the run keeps polling.
- **E2E test reports message loss** — make sure the Fleet State Manager is running *before* you start the test, and that no other fake drone script is publishing at the same time.
- **`confluent-kafka` fails to install** — `pip install --upgrade pip`, then retry.

"""Where problems come from: a synthetic generator (tests, benchmarks) and the live
system's PostgreSQL tables (fleet_state, vertiport_state, vertiport_slots)  [US4, US5]."""

from __future__ import annotations

import json
import random
import time

from common.vertiports import SITES
from optimization.problem import Drone, ModelConfig, Problem, Slot, Vertiport

SLOT_SECONDS = 30            # same window length as the vertiport simulator
LAT_RANGE = (33.18, 33.25)   # Denton box used by the drone simulator
LON_RANGE = (-97.17, -97.08)


def _priority(battery: float, status: str) -> float:
    if status == "EMERGENCY":
        return 5.0
    if status == "LOW_BATTERY" or battery < 25:
        return 3.0
    return 1.0


def synthetic(n_drones: int, seed: int = 0, horizon_s: int = 1200, busy_fraction: float = 0.3,
              clustered: bool = False, t0_epoch: float | None = None,
              config: ModelConfig | None = None) -> Problem:
    """Random drones over Denton heading for the 5 real vertiports. busy_fraction of the
    pad windows are already taken (reserved or blocked) and left out.

    clustered=True puts every drone within ~400 m of one point, all wanting the same
    vertiport: their direct routes cross and they compete for the same pads, so the
    solver has to separate them by altitude layer, time or destination."""
    rng = random.Random(seed)
    t0 = t0_epoch if t0_epoch is not None else float(int(time.time()))
    vertiports = {vid: Vertiport(vid, lat, lon) for vid, (lat, lon, _) in SITES.items()}
    centre = (rng.uniform(*LAT_RANGE), rng.uniform(*LON_RANGE))
    target = rng.choice(list(SITES))
    drones = []
    for i in range(1, n_drones + 1):
        battery = rng.uniform(30, 100)
        if clustered:
            lat, lon = centre[0] + rng.uniform(-0.0036, 0.0036), centre[1] + rng.uniform(-0.0043, 0.0043)
            speed, preferred = rng.uniform(11, 13), target
        else:
            lat, lon = rng.uniform(*LAT_RANGE), rng.uniform(*LON_RANGE)
            speed, preferred = rng.uniform(8, 15), rng.choice(list(SITES))
        drones.append(Drone(f"drone-{i:03d}", lat, lon, speed, battery, preferred, _priority(battery, "EN_ROUTE")))
    base = int(t0) // SLOT_SECONDS * SLOT_SECONDS
    slots = []
    for vid, (_, _, pads) in SITES.items():
        for k in range(horizon_s // SLOT_SECONDS + 1):
            start = base + k * SLOT_SECONDS
            for p in range(1, pads + 1):
                if rng.random() >= busy_fraction:
                    slots.append(Slot(f"{vid}-PAD-{p}-{start}", vid, f"PAD-{p}", start - t0, start + SLOT_SECONDS - t0))
    return Problem(drones, vertiports, slots, t0, config or ModelConfig())


# Live traffic: a drone's destination is its mission, so landing elsewhere must be worth it.
# A 15-minute penalty means a normal drone is only diverted when its own vertiport has no slot,
# while an emergency (priority 5) or low-battery (3) drone still goes to the nearest free pad.
# (The synthetic lab scenarios keep the 2-minute default, so their results stay comparable.)
LIVE_CONFIG = ModelConfig(divert_penalty_s=900.0)


def from_database(conn, horizon_s: int = 1200, active_within_s: int = 30, max_drones: int | None = None,
                  config: ModelConfig | None = None, drone_ids: set[str] | None = None,
                  exclude_slot_ids: set[str] | None = None) -> Problem:
    """Snapshot of the live system.

    Drones: fleet_state rows updated in the last `active_within_s` seconds (LANDED excluded).
    Slots:  AVAILABLE rows of vertiport_slots, which cover the next 5 minutes. Beyond that
            nothing is published yet, so windows up to `horizon_s` are assumed free for pads
            that are not currently BLOCKED.
    drone_ids:        only these drones (the route service re-plans a few at a time)  [US8]
    exclude_slot_ids: slots already dispatched but not yet confirmed by the vertiport  [US8]
    """
    t0 = conn.execute("SELECT extract(epoch FROM now())").fetchone()[0]
    t0 = float(t0)
    rows = conn.execute(
        """SELECT drone_id, lat, lon, speed_mps, battery_pct, destination_vertiport, status
           FROM fleet_state
           WHERE updated_at > now() - make_interval(secs => %s) AND status <> 'LANDED'
           ORDER BY drone_id""", (active_within_s,)).fetchall()
    drones = [Drone(r[0], r[1], r[2], r[3] or 0.0, r[4] if r[4] is not None else 100.0, r[5],
                    _priority(r[4] or 100.0, r[6] or ""), r[6] or "") for r in rows]
    if drone_ids is not None:
        drones = [d for d in drones if d.id in drone_ids]
    if max_drones:
        drones = sorted(drones, key=lambda d: (-d.priority, d.id))[:max_drones]

    vertiports, pads = {}, {}
    for vid, lat, lon, status, pad_json in conn.execute(
            "SELECT vertiport_id, lat, lon, status, pads FROM vertiport_state ORDER BY vertiport_id"):
        vertiports[vid] = Vertiport(vid, lat, lon)
        pad_list = pad_json if isinstance(pad_json, list) else json.loads(pad_json)
        pads[vid] = [(p["pad_id"], p["state"]) for p in pad_list]

    known: dict[tuple[str, str, int], str] = {}
    last_published: dict[str, int] = {}
    for vid, pad, start, state in conn.execute(
            "SELECT vertiport_id, pad_id, extract(epoch FROM start_ts)::bigint, state FROM vertiport_slots"):
        known[(vid, pad, start)] = state
        last_published[vid] = max(last_published.get(vid, 0), start)

    base = int(t0) // SLOT_SECONDS * SLOT_SECONDS
    slots = []
    for vid in vertiports:
        for k in range(horizon_s // SLOT_SECONDS + 1):
            start = base + k * SLOT_SECONDS
            for pad_id, pad_state in pads[vid]:
                state = known.get((vid, pad_id, start))
                if state is None:   # not published: assume free beyond the published horizon
                    state = "AVAILABLE" if start > last_published.get(vid, 0) and pad_state != "BLOCKED" else "UNKNOWN"
                slot_id = f"{vid}-{pad_id}-{start}"
                if exclude_slot_ids and slot_id in exclude_slot_ids:
                    continue
                if state == "AVAILABLE" and start + SLOT_SECONDS > t0:
                    slots.append(Slot(slot_id, vid, pad_id, start - t0, start + SLOT_SECONDS - t0))
    return Problem(drones, vertiports, slots, t0, config or LIVE_CONFIG)

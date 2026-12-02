"""Route and slot assignment problem  —  shared by every optimizer  [US4, US5].

The task: give each drone a landing slot (vertiport, pad, 30 s window) and a route
to it, such that no two drones use the same slot and no two routes come closer than
the separation minimum. Routes are straight lines flown at one of three altitude
layers; a drone that would arrive before its window holds at its current position
first, then flies. Drones on different layers never conflict.

    option  = (drone, slot, altitude layer)   -> depart, arrive, battery, cost
    cost    = priority x arrival time  (+ penalty for diverting from the drone's
              preferred vertiport, + a small penalty per higher layer)

Every solver chooses at most one option per drone. `validate()` checks a solution
from scratch, independently of the solver that produced it.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from datetime import datetime, timezone

R_EARTH_M = 6_371_000.0
UNASSIGNED_PENALTY = 3600.0   # cost of leaving a drone without a slot (1 hour of delay)


@dataclass(frozen=True)
class ModelConfig:
    layers_m: tuple[float, ...] = (60.0, 90.0, 120.0)   # altitude layers
    separation_m: float = 150.0          # minimum horizontal distance on the same layer
    land_margin_s: float = 10.0          # must arrive at least this long before the window ends
    battery_pct_per_km: float = 5.0      # matches the drone simulator's drain at cruise speed
    battery_reserve_pct: float = 10.0    # never plan a landing below this
    divert_penalty_s: float = 120.0      # cost of landing somewhere other than the preferred vertiport
    layer_penalty_s: float = 5.0         # per layer above the lowest (climb energy)
    max_wait_s: float = 900.0            # never hold longer than this
    default_speed_mps: float = 12.0      # for drones reporting speed 0 (holding, emergency)


@dataclass(frozen=True)
class Drone:
    id: str
    lat: float
    lon: float
    speed_mps: float
    battery_pct: float
    preferred: str | None = None         # destination_vertiport from telemetry
    priority: float = 1.0                # emergency / low-battery drones weigh more
    status: str = "EN_ROUTE"


@dataclass(frozen=True)
class Vertiport:
    id: str
    lat: float
    lon: float


@dataclass(frozen=True)
class Slot:
    slot_id: str
    vertiport_id: str
    pad_id: str
    start_s: float                       # seconds after the problem's t0
    end_s: float


@dataclass(frozen=True)
class Option:
    index: int                           # unique within a Problem
    drone_id: str
    slot: Slot
    layer: int                           # index into ModelConfig.layers_m
    depart_s: float                      # leaves its holding point (0 = immediately)
    arrive_s: float
    distance_m: float
    battery_at_arrival: float
    cost: float
    start_xy: tuple[float, float]        # local metres
    end_xy: tuple[float, float]


def haversine_m(lat1, lon1, lat2, lon2) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * R_EARTH_M * math.asin(math.sqrt(a))


@dataclass
class Problem:
    drones: list[Drone]
    vertiports: dict[str, Vertiport]
    slots: list[Slot]                    # AVAILABLE slots only
    t0_epoch: float                      # wall-clock time of t = 0
    config: ModelConfig = field(default_factory=ModelConfig)
    # [US8] routes already dispatched to other drones (not re-planned now). New options must
    # keep their separation from these and may not use their slots. Add with commit_route().
    committed: list[Option] = field(default_factory=list)

    def __post_init__(self):
        lats = [d.lat for d in self.drones] + [v.lat for v in self.vertiports.values()]
        lons = [d.lon for d in self.drones] + [v.lon for v in self.vertiports.values()]
        self._lat0 = sum(lats) / len(lats) if lats else 0.0
        self._lon0 = sum(lons) / len(lons) if lons else 0.0
        self._slots_by_vp: dict[str, list[Slot]] = {}
        for s in sorted(self.slots, key=lambda s: (s.start_s, s.pad_id)):
            self._slots_by_vp.setdefault(s.vertiport_id, []).append(s)
        self._slot_ids = {s.slot_id for s in self.slots}
        self._options: dict[str, list[Option]] = {}
        self._next_index = 0
        self._conflicts: dict[tuple[int, int], bool] = {}
        self.drone_by_id = {d.id: d for d in self.drones}

    # ---- geometry -----------------------------------------------------------------
    def xy(self, lat: float, lon: float) -> tuple[float, float]:
        """Local flat coordinates in metres (fine at city scale)."""
        k = math.pi / 180 * R_EARTH_M
        return ((lon - self._lon0) * k * math.cos(math.radians(self._lat0)), (lat - self._lat0) * k)

    def commit_route(self, drone_id: str, lat: float, lon: float, vertiport_id: str, pad_id: str,
                     slot_id: str, layer: int, depart_s: float, arrive_s: float,
                     window_start_s: float, window_end_s: float) -> Option:
        """Register a route that is already flying (dispatched earlier) as an obstacle  [US8].
        Times are seconds after t0; lat/lon is the drone's position now. Call before options()."""
        vp = self.vertiports[vertiport_id]
        o = Option(-1 - len(self.committed), drone_id, Slot(slot_id, vertiport_id, pad_id, window_start_s, window_end_s),
                   layer, max(0.0, depart_s), max(0.0, arrive_s), haversine_m(lat, lon, vp.lat, vp.lon), 0.0, 0.0,
                   self.xy(lat, lon), self.xy(vp.lat, vp.lon))
        self.committed.append(o)
        self._options.clear()
        return o

    def _clear_of_committed(self, o: Option) -> bool:
        for c in self.committed:
            if c.slot.slot_id == o.slot.slot_id:
                return False
            if c.layer == o.layer and min_separation(o, c) < self.config.separation_m:
                return False
        return True

    # ---- candidate options --------------------------------------------------------
    def options(self, drone_id: str) -> list[Option]:
        """Every feasible option for one drone, cheapest first (cached)."""
        if drone_id not in self._options:
            self._options[drone_id] = sorted(self._build_options(self.drone_by_id[drone_id]),
                                             key=lambda o: (o.cost, o.slot.start_s, o.slot.pad_id, o.layer))
        return self._options[drone_id]

    def _build_options(self, d: Drone) -> list[Option]:
        cfg = self.config
        speed = d.speed_mps if d.speed_mps > 0.5 else cfg.default_speed_mps
        out = []
        for vp in self.vertiports.values():
            dist = haversine_m(d.lat, d.lon, vp.lat, vp.lon)
            battery = d.battery_pct - dist / 1000 * cfg.battery_pct_per_km
            if battery < cfg.battery_reserve_pct:
                continue                                    # cannot reach this vertiport safely
            flight = dist / speed
            divert = cfg.divert_penalty_s if d.preferred and d.preferred != vp.id else 0.0
            for slot in self._slots_by_vp.get(vp.id, []):
                if flight > slot.end_s - cfg.land_margin_s:
                    continue                                # would miss the window
                arrive = max(flight, slot.start_s)
                wait = arrive - flight
                if wait > cfg.max_wait_s:
                    continue
                for layer in range(len(cfg.layers_m)):
                    cost = d.priority * arrive + divert + cfg.layer_penalty_s * layer
                    o = Option(self._next_index, d.id, slot, layer, wait, arrive, dist,
                               battery, cost, self.xy(d.lat, d.lon), self.xy(vp.lat, vp.lon))
                    if self.committed and not self._clear_of_committed(o):
                        continue                            # clashes with a route already flying
                    out.append(o)
                    self._next_index += 1
        return out

    # ---- conflicts ----------------------------------------------------------------
    def conflict(self, a: Option, b: Option) -> bool:
        """True if two options cannot both be chosen."""
        if a.drone_id == b.drone_id or a.slot.slot_id == b.slot.slot_id:
            return True
        if a.layer != b.layer:
            return False
        key = (a.index, b.index) if a.index < b.index else (b.index, a.index)
        if key not in self._conflicts:
            self._conflicts[key] = min_separation(a, b) < self.config.separation_m
        return self._conflicts[key]

    def slot_exists(self, slot_id: str) -> bool:
        return slot_id in self._slot_ids


def _position(o: Option, t: float) -> tuple[float, float]:
    if t <= o.depart_s or o.arrive_s <= o.depart_s:
        return o.start_xy if t <= o.depart_s else o.end_xy
    f = min(1.0, (t - o.depart_s) / (o.arrive_s - o.depart_s))
    return (o.start_xy[0] + f * (o.end_xy[0] - o.start_xy[0]),
            o.start_xy[1] + f * (o.end_xy[1] - o.start_xy[1]))


def min_separation(a: Option, b: Option) -> float:
    """Exact closest approach of two drones while both are airborne (t in [0, first landing]).

    Each trajectory is 'hold at start until depart, then straight line to the vertiport',
    so between breakpoints both move linearly and the closest point has a closed form.
    """
    end = min(a.arrive_s, b.arrive_s)
    cuts = sorted({0.0, end, *(t for t in (a.depart_s, b.depart_s) if 0.0 < t < end)})
    best = math.inf
    for t0, t1 in zip(cuts, cuts[1:] or [end]):
        pa0, pb0 = _position(a, t0), _position(b, t0)
        pa1, pb1 = _position(a, t1), _position(b, t1)
        r0 = (pa0[0] - pb0[0], pa0[1] - pb0[1])
        dt = t1 - t0
        if dt <= 0:
            best = min(best, math.hypot(*r0))
            continue
        v = ((pa1[0] - pb1[0] - r0[0]) / dt, (pa1[1] - pb1[1] - r0[1]) / dt)
        vv = v[0] ** 2 + v[1] ** 2
        tau = 0.0 if vv == 0 else max(0.0, min(dt, -(r0[0] * v[0] + r0[1] * v[1]) / vv))
        best = min(best, math.hypot(r0[0] + v[0] * tau, r0[1] + v[1] * tau))
    return best


# ---- solutions ------------------------------------------------------------------------

@dataclass
class Solution:
    assignments: dict[str, Option]                       # drone_id -> chosen option
    unassigned: dict[str, str]                           # drone_id -> reason
    solver: str
    runtime_s: float = 0.0
    details: dict = field(default_factory=dict)

    @property
    def total_cost(self) -> float:
        return sum(o.cost for o in self.assignments.values()) + UNASSIGNED_PENALTY * len(self.unassigned)

    def to_dict(self, problem: Problem) -> dict:
        def when(s):
            return datetime.fromtimestamp(problem.t0_epoch + s, timezone.utc).isoformat()
        routes = []
        for d_id, o in sorted(self.assignments.items()):
            d, vp = problem.drone_by_id[d_id], problem.vertiports[o.slot.vertiport_id]
            alt = problem.config.layers_m[o.layer]
            routes.append({
                "drone_id": d_id, "vertiport_id": vp.id, "pad_id": o.slot.pad_id, "slot_id": o.slot.slot_id,
                "altitude_m": alt, "layer": o.layer, "depart_at": when(o.depart_s), "arrive_at": when(o.arrive_s),
                "depart_s": round(o.depart_s, 1), "arrive_s": round(o.arrive_s, 1),
                "window_start_s": round(o.slot.start_s, 1), "window_end_s": round(o.slot.end_s, 1),
                "wait_s": round(o.depart_s, 1), "distance_m": round(o.distance_m),
                "battery_at_arrival_pct": round(o.battery_at_arrival, 1), "cost": round(o.cost, 1),
                "waypoints": [{"lat": d.lat, "lon": d.lon, "alt_m": alt}, {"lat": vp.lat, "lon": vp.lon, "alt_m": alt}],
            })
        return {"solver": self.solver, "total_cost": round(self.total_cost, 1), "runtime_s": round(self.runtime_s, 3),
                "assigned": len(self.assignments), "unassigned": self.unassigned, "details": self.details,
                "routes": routes}


def closest_approach(solution: Solution) -> float | None:
    """Smallest distance between any two planned drones on the same layer (None if no such pair)."""
    chosen = list(solution.assignments.values())
    gaps = [min_separation(a, b) for i, a in enumerate(chosen) for b in chosen[i + 1:] if a.layer == b.layer]
    return min(gaps) if gaps else None


def validate(problem: Problem, solution: Solution) -> list[str]:
    """Independent check of a solution. Returns readable violations (empty = valid)."""
    cfg, errors = problem.config, []
    covered = set(solution.assignments) | set(solution.unassigned)
    for d in problem.drones:
        if d.id not in covered:
            errors.append(f"{d.id}: neither assigned nor reported unassigned")
    if set(solution.assignments) & set(solution.unassigned):
        errors.append("a drone is both assigned and unassigned")
    used: dict[str, str] = {}
    chosen = list(solution.assignments.items())
    for d_id, o in chosen:
        d = problem.drone_by_id.get(d_id)
        if d is None or o.drone_id != d_id:
            errors.append(f"{d_id}: option belongs to {o.drone_id}")
            continue
        if not problem.slot_exists(o.slot.slot_id):
            errors.append(f"{d_id}: slot {o.slot.slot_id} is not available")
        if o.slot.slot_id in used:
            errors.append(f"{d_id}: slot {o.slot.slot_id} already given to {used[o.slot.slot_id]}")
        used[o.slot.slot_id] = d_id
        vp = problem.vertiports[o.slot.vertiport_id]
        dist = haversine_m(d.lat, d.lon, vp.lat, vp.lon)
        speed = d.speed_mps if d.speed_mps > 0.5 else cfg.default_speed_mps
        if d.battery_pct - dist / 1000 * cfg.battery_pct_per_km < cfg.battery_reserve_pct - 1e-6:
            errors.append(f"{d_id}: lands below the {cfg.battery_reserve_pct}% battery reserve")
        if o.arrive_s + 1e-6 < dist / speed or o.arrive_s + 1e-6 < o.slot.start_s:
            errors.append(f"{d_id}: arrives too early for its flight time or window")
        if o.arrive_s > o.slot.end_s - cfg.land_margin_s + 1e-6:
            errors.append(f"{d_id}: arrives after its window")
    for i, (da, a) in enumerate(chosen):
        for db, b in chosen[i + 1:]:
            if a.layer == b.layer and (sep := min_separation(a, b)) < cfg.separation_m:
                errors.append(f"{da} and {db}: {sep:.0f} m apart at {cfg.layers_m[a.layer]:.0f} m altitude")
        for c in problem.committed:                       # [US8] routes already flying
            if c.slot.slot_id == a.slot.slot_id:
                errors.append(f"{da}: slot {a.slot.slot_id} already dispatched to {c.drone_id}")
            elif c.layer == a.layer and (sep := min_separation(a, c)) < cfg.separation_m:
                errors.append(f"{da} and {c.drone_id} (dispatched): {sep:.0f} m apart at "
                              f"{cfg.layers_m[a.layer]:.0f} m altitude")
    return errors

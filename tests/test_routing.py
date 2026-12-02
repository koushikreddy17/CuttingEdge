"""US7 / US8 tests: route commands, slot bookings, committed routes, gRPC plumbing. No database needed."""

import time
from concurrent import futures
from datetime import datetime, timedelta, timezone

import grpc
import pytest

from common.rpc import aeroquanta_pb2 as pb
from common.rpc import aeroquanta_pb2_grpc as pb_grpc
from common.rpc_client import EdgeStreamClient
from common.vertiports import SITES
from edge.drone_node.fake_drone import FakeDrone, make_fleet
from edge.vertiport_node.fake_vertiport import Vertiport, make_vertiports
from optimization.classical.greedy import solve_greedy
from optimization.problem import validate
from optimization.scenarios import synthetic

T0 = datetime(2026, 12, 1, 12, 0, 0, tzinfo=timezone.utc)   # on a 30 s boundary


def booking(vp, pad, start, drone="drone-001", bid="b1", kind=pb.SlotBooking.BOOK):
    ws = int(start.timestamp())
    return pb.SlotBooking(booking_id=bid, kind=kind, vertiport_id=vp.id, pad_id=pad, slot_id=f"{vp.id}-{pad}-{ws}",
                          drone_id=drone, window_start=ws, window_end=ws + 30, arrive_at=ws + 5)


def managed_port(**kw) -> Vertiport:
    import random
    lat, lon, pads = SITES["VP-WEST"]
    vp = Vertiport("VP-WEST", lat, lon, pads, random.Random(1), [], arrival_rate=0.0, **kw)
    vp.managed = True
    return vp


# ---- vertiport bookings ---------------------------------------------------------------------

def test_vertiport_accepts_a_booking_and_publishes_it_as_reserved():
    vp = managed_port(block_rate=0.0)
    vp.step(T0)
    start = T0 + timedelta(seconds=60)
    assert vp.handle_booking(booking(vp, "PAD-1", start), T0) == "ACCEPTED"
    assert vp.outbox[-1][3] == "ACCEPTED"
    slot = next(s for s in vp.status_message(T0)["slots"] if s["slot_id"] == f"VP-WEST-PAD-1-{int(start.timestamp())}")
    assert (slot["state"], slot["reserved_by"], slot["purpose"]) == ("RESERVED", "drone-001", "LANDING")
    msg = vp.status_message(T0)
    assert msg["queue"] == ["drone-001"]                     # booked inbound drone
    pad = next(p for p in msg["pads"] if p["pad_id"] == "PAD-1")
    assert pad["state"] == "RESERVED" and pad["drone_id"] == "drone-001"   # landing within 60 s
    assert next(p for p in vp.status_message(start + timedelta(seconds=5))["pads"] if p["pad_id"] == "PAD-1")["state"] == "OCCUPIED"


def test_vertiport_rejects_a_taken_or_blocked_window():
    vp = managed_port(block_rate=0.0)
    vp.step(T0)
    start = T0 + timedelta(seconds=60)
    vp.handle_booking(booking(vp, "PAD-1", start), T0)
    assert vp.handle_booking(booking(vp, "PAD-1", start, drone="drone-002", bid="b2"), T0) == "REJECTED"
    assert "already booked" in vp.outbox[-1][4]
    vp.pads[1].blocked_until = T0 + timedelta(seconds=120)
    assert vp.handle_booking(booking(vp, "PAD-2", start, drone="drone-003", bid="b3"), T0) == "REJECTED"
    assert "blocked" in vp.outbox[-1][4]
    assert vp.handle_booking(booking(vp, "PAD-1", T0 - timedelta(seconds=60), drone="drone-004", bid="b4"), T0) == "REJECTED"


def test_blocking_a_pad_cancels_its_bookings_and_landings_complete():
    vp = managed_port(block_rate=1000.0)                      # the next step blocks a pad for sure
    vp.step(T0)
    for k, pad in enumerate(("PAD-1", "PAD-2", "PAD-3")):
        vp.handle_booking(booking(vp, pad, T0 + timedelta(seconds=30), drone=f"drone-00{k + 1}", bid=f"b{k}"), T0)
    vp.outbox.clear()
    events = vp.step(T0 + timedelta(seconds=1))
    assert any(e["event_type"] == "PAD_STATUS_CHANGED" and e["details"]["new_state"] == "BLOCKED" for e in events)
    cancelled = [o for o in vp.outbox if o[3] == "CANCELLED"]
    assert len(cancelled) == 1 and "blocked" in cancelled[0][4]
    vp.block_rate = 0.0
    vp.outbox.clear()
    vp.step(T0 + timedelta(seconds=61))                       # both remaining windows are over
    assert sorted(o[3] for o in vp.outbox) == ["COMPLETED", "COMPLETED"] and not vp.bookings


def test_cancel_releases_the_slot_and_a_reroute_replaces_the_old_window():
    vp = managed_port(block_rate=0.0)
    vp.step(T0)
    vp.handle_booking(booking(vp, "PAD-1", T0 + timedelta(seconds=60), bid="b1"), T0)
    vp.handle_booking(booking(vp, "PAD-2", T0 + timedelta(seconds=90), bid="b2"), T0)   # same drone, new window
    assert [b.booking_id for b in vp.bookings.values()] == ["b2"]
    vp.handle_booking(booking(vp, "PAD-2", T0 + timedelta(seconds=90), bid="b2", kind=pb.SlotBooking.CANCEL), T0)
    assert not vp.bookings


def test_unmanaged_vertiports_still_simulate_their_own_arrivals():
    ports = make_vertiports(seed=4, arrival_rate=5.0)
    for k in range(5):
        for p in ports:
            p.step(T0 + timedelta(seconds=2 * k))
    assert sum(p.landings for p in ports) > 0


# ---- drones following commands --------------------------------------------------------------

def command(d: FakeDrone, vp="VP-CENTRAL", depart_in=5.0, now=1000.0, alt=90.0):
    lat, lon, _ = SITES[vp]
    from optimization.problem import haversine_m
    dist = haversine_m(d.lat, d.lon, lat, lon)
    arrive = now + depart_in + dist / 12.0
    ws = arrive - 5
    return pb.RouteCommand(command_id="c1", kind=pb.RouteCommand.ROUTE, drone_id=d.id, vertiport_id=vp, pad_id="PAD-1",
                           slot_id="s", altitude_m=alt, depart_at=now + depart_in, arrive_at=arrive, window_start=ws,
                           window_end=ws + 30, target_lat=lat, target_lon=lon)


def test_drone_holds_climbs_flies_and_lands_on_its_slot():
    d = make_fleet(1, seed=2)[0]
    d.EMERGENCY_RATE_PER_S = 0.0
    now = 1000.0
    cmd = command(d, now=now)
    d.apply_command(cmd)
    d.step(1.0, now + 1)
    assert d.status == "HOLDING" and d.speed_mps == 0.0 and d.dest == "VP-CENTRAL"
    t = now + 1
    while d.status != "LANDED" and t < cmd.window_end:
        t += 1.0
        d.step(1.0, t)
    assert d.status == "LANDED"
    assert cmd.window_start <= t <= cmd.window_end
    assert d.outbox == [("c1", pb.CommandAck.COMPLETED, "landed on VP-CENTRAL PAD-1")]
    assert d.cmd is None


def test_drone_reports_missed_when_the_window_has_passed():
    d = make_fleet(1, seed=2)[0]
    cmd = command(d, now=1000.0)
    d.apply_command(cmd)
    d.step(1.0, cmd.window_end + 25)                          # far away, long after the window
    assert d.outbox and d.outbox[0][1] == pb.CommandAck.MISSED and d.cmd is None


def test_a_landed_drone_declines_a_late_command():
    d = make_fleet(1, seed=2)[0]
    d.status = "LANDED"
    d.apply_command(command(d))
    assert d.cmd is None and d.outbox == [("c1", pb.CommandAck.MISSED, "already landed")]


def test_managed_drone_without_a_slot_hovers_then_lands():
    d = make_fleet(1, seed=2)[0]
    d.managed = True
    d.lat, d.lon = d.dest_lat, d.dest_lon + 0.0001             # at its vertiport
    d.step(1.0, 100.0)
    assert d.status == "HOLDING"
    d.step(1.0, 100.0 + d.MANAGED_WAIT_S + 1)
    assert d.status == "LANDED"                               # fail-safe after the wait


# ---- committed routes in the problem ----------------------------------------------------------

def test_new_options_keep_clear_of_routes_already_flying():
    p = synthetic(3, seed=5, busy_fraction=0.5, clustered=True)
    first = solve_greedy(p)
    o = next(iter(first.assignments.values()))
    d = p.drone_by_id[o.drone_id]
    # same drones again, but one route is now "in flight"
    q = synthetic(3, seed=5, busy_fraction=0.5, clustered=True, t0_epoch=p.t0_epoch)
    q.drones = [x for x in q.drones if x.id != d.id]
    q.drone_by_id = {x.id: x for x in q.drones}
    q.commit_route(d.id, d.lat, d.lon, o.slot.vertiport_id, o.slot.pad_id, o.slot.slot_id, o.layer,
                   o.depart_s, o.arrive_s, o.slot.start_s, o.slot.end_s)
    sol = solve_greedy(q)
    assert not validate(q, sol)
    assert all(a.slot.slot_id != o.slot.slot_id for a in sol.assignments.values())
    # validate() also catches a plan that ignores the committed route
    bad = solve_greedy(synthetic(3, seed=5, busy_fraction=0.5, clustered=True, t0_epoch=p.t0_epoch))
    bad.assignments = {k: v for k, v in bad.assignments.items() if k != d.id}
    bad.unassigned = {}
    q2 = q
    clash = next((a for a in first.assignments.values() if a.drone_id != d.id), None)
    if clash is not None:
        from optimization.problem import Solution
        s2 = Solution({clash.drone_id: clash.__class__(**{**clash.__dict__, "slot": o.slot})}, {}, "test")
        assert any("already dispatched" in e for e in validate(q2, s2))


# ---- gRPC plumbing ------------------------------------------------------------------------------

class FakeRouteService(pb_grpc.RouteServiceServicer):
    """Streams one command, records the acknowledgements."""

    def __init__(self):
        self.acks = []

    def SubscribeCommands(self, request, context):
        yield pb.RouteCommand(command_id="c42", kind=pb.RouteCommand.ROUTE, drone_id=request.drone_ids[0],
                              vertiport_id="VP-NORTH", sent_at=time.time())
        while context.is_active():
            time.sleep(0.05)

    def AckCommand(self, request, context):
        self.acks.append((request.command_id, request.status))
        return pb.AckReply(ok=True)


def test_edge_client_receives_commands_and_acknowledges_them():
    svc = FakeRouteService()
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=4))
    pb_grpc.add_RouteServiceServicer_to_server(svc, server)
    port = server.add_insecure_port("127.0.0.1:0")
    server.start()
    client = EdgeStreamClient(f"127.0.0.1:{port}", "test-node", "drone", ["drone-007"]).start()
    try:
        deadline = time.time() + 10
        got = []
        while time.time() < deadline and not got:
            got = client.drain()
            time.sleep(0.05)
        assert got and got[0].command_id == "c42" and got[0].drone_id == "drone-007"
        assert client.connected.is_set()
        client.reply(pb.CommandAck(command_id="c42", drone_id="drone-007", status=pb.CommandAck.COMPLETED))
        while time.time() < deadline and len(svc.acks) < 2:
            time.sleep(0.05)
        assert svc.acks == [("c42", pb.CommandAck.RECEIVED), ("c42", pb.CommandAck.COMPLETED)]
    finally:
        client.stop()
        server.stop(0)


def test_edge_client_kind_is_checked():
    with pytest.raises(ValueError):
        EdgeStreamClient("x:1", "n", "satellite", [])

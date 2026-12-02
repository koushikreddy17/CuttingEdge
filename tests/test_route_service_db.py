"""Route service against a real PostgreSQL (skipped when none is reachable at PG_DSN):
start the gRPC server, connect a drone node, check status, re-plan and acknowledgement handling."""

import time

import grpc
import psycopg
import pytest

from common import config
from common.rpc import aeroquanta_pb2 as pb
from common.rpc import aeroquanta_pb2_grpc as pb_grpc


@pytest.fixture(scope="module")
def service():
    try:
        psycopg.connect(config.PG_DSN, connect_timeout=2).close()
    except psycopg.OperationalError as e:
        pytest.skip(f"PostgreSQL not reachable at PG_DSN: {str(e).strip().splitlines()[0]}")
    from cloud.route_service.server import serve
    server, svc, port = serve(port=0, block=False, auto_replan=False, interval_s=1.0)
    yield svc, pb_grpc.RouteServiceStub(grpc.insecure_channel(f"localhost:{port}"))
    svc.close()
    server.stop(0)


def test_status_auto_replan_and_streams(service):
    svc, stub = service
    st = stub.GetStatus(pb.StatusRequest(), timeout=5)
    assert st.auto_replan is False and st.drone_nodes == 0
    stream = stub.SubscribeCommands(pb.DroneSubscription(node_id="t-node", drone_ids=["drone-901"]), timeout=10)
    deadline = time.time() + 5
    while stub.GetStatus(pb.StatusRequest(), timeout=5).drones_reachable == 0 and time.time() < deadline:
        time.sleep(0.1)
    assert stub.GetStatus(pb.StatusRequest(), timeout=5).drones_reachable == 1
    assert stub.SetAutoReplan(pb.AutoReplanRequest(enabled=True), timeout=5).auto_replan is True
    stub.SetAutoReplan(pb.AutoReplanRequest(enabled=False), timeout=5)
    # drone-901 is not flying (no telemetry), so nothing needs a route
    r = stub.Replan(pb.ReplanRequest(all_active=True), timeout=30)
    assert r.ok and "no drone needs a route" in r.message
    # acknowledgements for unknown commands are harmless
    assert stub.AckCommand(pb.CommandAck(command_id="nope", drone_id="drone-901", status=pb.CommandAck.RECEIVED),
                           timeout=5).ok
    assert stub.ReportBooking(pb.BookingUpdate(booking_id="nope", status=pb.BookingUpdate.REJECTED), timeout=5).ok
    stream.cancel()

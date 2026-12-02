"""gRPC client side for the edge simulators  [US7].

Each simulator process opens ONE server stream to the route service for all the drones
(or vertiports) it runs, and sends replies with small unary calls. Both run in background
threads so the 1-second simulation loop never waits on the network; the stream reconnects
by itself (with back-off) when the route service restarts.

    client = EdgeStreamClient("route-service:50051", "drone-sim-0", kind="drone", ids=[...])
    client.start()
    for cmd in client.drain():          # RouteCommand messages received since the last call
        ...
    client.reply(pb.CommandAck(...))    # queued, sent in the background
"""

from __future__ import annotations

import queue
import threading
import time

import grpc

from common.rpc import aeroquanta_pb2 as pb
from common.rpc import aeroquanta_pb2_grpc as pb_grpc


class EdgeStreamClient:
    def __init__(self, address: str, node_id: str, kind: str, ids: list[str], log_prefix: str = "[grpc]"):
        if kind not in ("drone", "vertiport"):
            raise ValueError("kind must be 'drone' or 'vertiport'")
        self.address, self.node_id, self.kind, self.ids = address, node_id, kind, list(ids)
        self.inbox: queue.Queue = queue.Queue()
        self.outbox: queue.Queue = queue.Queue()
        self.connected = threading.Event()
        self.stopped = threading.Event()
        self.received = 0
        self.replies_sent = 0
        self.prefix = log_prefix
        self._call = None
        self._channel = None

    # ---- public ----------------------------------------------------------------------
    def start(self):
        threading.Thread(target=self._stream_loop, name=f"{self.kind}-stream", daemon=True).start()
        threading.Thread(target=self._reply_loop, name=f"{self.kind}-replies", daemon=True).start()
        return self

    def drain(self) -> list:
        out = []
        while True:
            try:
                out.append(self.inbox.get_nowait())
            except queue.Empty:
                return out

    def reply(self, message):
        self.outbox.put(message)

    def stop(self):
        self.stopped.set()
        if self._call is not None:
            self._call.cancel()
        if self._channel is not None:
            self._channel.close()

    # ---- internals --------------------------------------------------------------------
    def _send(self, stub, message):
        if isinstance(message, pb.CommandAck):
            stub.AckCommand(message, timeout=5)
        else:
            stub.ReportBooking(message, timeout=5)
        self.replies_sent += 1

    def _stream_loop(self):
        backoff = 1.0
        while not self.stopped.is_set():
            try:
                self._channel = grpc.insecure_channel(self.address)
                grpc.channel_ready_future(self._channel).result(timeout=5)
                stub = pb_grpc.RouteServiceStub(self._channel)
                if self.kind == "drone":
                    self._call = stub.SubscribeCommands(pb.DroneSubscription(node_id=self.node_id, drone_ids=self.ids))
                else:
                    self._call = stub.SubscribeBookings(pb.VertiportSubscription(node_id=self.node_id,
                                                                                 vertiport_ids=self.ids))
                self.connected.set()
                print(f"{self.prefix} connected to route service {self.address}", flush=True)
                backoff = 1.0
                for message in self._call:
                    self.received += 1
                    if self.kind == "drone":
                        # acknowledge at once, from this thread, so the round trip measures the network
                        # and gRPC, not the simulation tick
                        try:
                            stub.AckCommand(pb.CommandAck(command_id=message.command_id, drone_id=message.drone_id,
                                                          status=pb.CommandAck.RECEIVED, received_at=time.time()),
                                            timeout=5)
                            self.replies_sent += 1
                        except grpc.RpcError:
                            pass
                    self.inbox.put(message)
            except grpc.FutureTimeoutError:
                pass
            except grpc.RpcError as e:
                if not self.stopped.is_set() and self.connected.is_set():
                    print(f"{self.prefix} stream closed ({e.code().name}); reconnecting", flush=True)
            finally:
                self.connected.clear()
                if self._channel is not None:
                    self._channel.close()
            if not self.stopped.is_set():
                self.stopped.wait(backoff)
                backoff = min(10.0, backoff * 2)

    def _reply_loop(self):
        channel = grpc.insecure_channel(self.address)
        stub = pb_grpc.RouteServiceStub(channel)
        while not self.stopped.is_set():
            try:
                message = self.outbox.get(timeout=1.0)
            except queue.Empty:
                continue
            for attempt in range(3):
                try:
                    self._send(stub, message)
                    break
                except grpc.RpcError:
                    if self.stopped.wait(1.0 + attempt):
                        break
        channel.close()

from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class DroneSubscription(_message.Message):
    __slots__ = ("node_id", "drone_ids")
    NODE_ID_FIELD_NUMBER: _ClassVar[int]
    DRONE_IDS_FIELD_NUMBER: _ClassVar[int]
    node_id: str
    drone_ids: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, node_id: _Optional[str] = ..., drone_ids: _Optional[_Iterable[str]] = ...) -> None: ...

class RouteCommand(_message.Message):
    __slots__ = ("command_id", "kind", "drone_id", "vertiport_id", "pad_id", "slot_id", "altitude_m", "depart_at", "arrive_at", "window_start", "window_end", "target_lat", "target_lon", "reason", "solver", "sent_at")
    class Kind(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
        __slots__ = ()
        KIND_UNSPECIFIED: _ClassVar[RouteCommand.Kind]
        ROUTE: _ClassVar[RouteCommand.Kind]
        REROUTE: _ClassVar[RouteCommand.Kind]
    KIND_UNSPECIFIED: RouteCommand.Kind
    ROUTE: RouteCommand.Kind
    REROUTE: RouteCommand.Kind
    COMMAND_ID_FIELD_NUMBER: _ClassVar[int]
    KIND_FIELD_NUMBER: _ClassVar[int]
    DRONE_ID_FIELD_NUMBER: _ClassVar[int]
    VERTIPORT_ID_FIELD_NUMBER: _ClassVar[int]
    PAD_ID_FIELD_NUMBER: _ClassVar[int]
    SLOT_ID_FIELD_NUMBER: _ClassVar[int]
    ALTITUDE_M_FIELD_NUMBER: _ClassVar[int]
    DEPART_AT_FIELD_NUMBER: _ClassVar[int]
    ARRIVE_AT_FIELD_NUMBER: _ClassVar[int]
    WINDOW_START_FIELD_NUMBER: _ClassVar[int]
    WINDOW_END_FIELD_NUMBER: _ClassVar[int]
    TARGET_LAT_FIELD_NUMBER: _ClassVar[int]
    TARGET_LON_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    SOLVER_FIELD_NUMBER: _ClassVar[int]
    SENT_AT_FIELD_NUMBER: _ClassVar[int]
    command_id: str
    kind: RouteCommand.Kind
    drone_id: str
    vertiport_id: str
    pad_id: str
    slot_id: str
    altitude_m: float
    depart_at: float
    arrive_at: float
    window_start: float
    window_end: float
    target_lat: float
    target_lon: float
    reason: str
    solver: str
    sent_at: float
    def __init__(self, command_id: _Optional[str] = ..., kind: _Optional[_Union[RouteCommand.Kind, str]] = ..., drone_id: _Optional[str] = ..., vertiport_id: _Optional[str] = ..., pad_id: _Optional[str] = ..., slot_id: _Optional[str] = ..., altitude_m: _Optional[float] = ..., depart_at: _Optional[float] = ..., arrive_at: _Optional[float] = ..., window_start: _Optional[float] = ..., window_end: _Optional[float] = ..., target_lat: _Optional[float] = ..., target_lon: _Optional[float] = ..., reason: _Optional[str] = ..., solver: _Optional[str] = ..., sent_at: _Optional[float] = ...) -> None: ...

class CommandAck(_message.Message):
    __slots__ = ("command_id", "drone_id", "status", "received_at", "detail")
    class Status(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
        __slots__ = ()
        STATUS_UNSPECIFIED: _ClassVar[CommandAck.Status]
        RECEIVED: _ClassVar[CommandAck.Status]
        COMPLETED: _ClassVar[CommandAck.Status]
        MISSED: _ClassVar[CommandAck.Status]
    STATUS_UNSPECIFIED: CommandAck.Status
    RECEIVED: CommandAck.Status
    COMPLETED: CommandAck.Status
    MISSED: CommandAck.Status
    COMMAND_ID_FIELD_NUMBER: _ClassVar[int]
    DRONE_ID_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    RECEIVED_AT_FIELD_NUMBER: _ClassVar[int]
    DETAIL_FIELD_NUMBER: _ClassVar[int]
    command_id: str
    drone_id: str
    status: CommandAck.Status
    received_at: float
    detail: str
    def __init__(self, command_id: _Optional[str] = ..., drone_id: _Optional[str] = ..., status: _Optional[_Union[CommandAck.Status, str]] = ..., received_at: _Optional[float] = ..., detail: _Optional[str] = ...) -> None: ...

class VertiportSubscription(_message.Message):
    __slots__ = ("node_id", "vertiport_ids")
    NODE_ID_FIELD_NUMBER: _ClassVar[int]
    VERTIPORT_IDS_FIELD_NUMBER: _ClassVar[int]
    node_id: str
    vertiport_ids: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, node_id: _Optional[str] = ..., vertiport_ids: _Optional[_Iterable[str]] = ...) -> None: ...

class SlotBooking(_message.Message):
    __slots__ = ("booking_id", "kind", "vertiport_id", "pad_id", "slot_id", "drone_id", "window_start", "window_end", "arrive_at", "sent_at")
    class Kind(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
        __slots__ = ()
        KIND_UNSPECIFIED: _ClassVar[SlotBooking.Kind]
        BOOK: _ClassVar[SlotBooking.Kind]
        CANCEL: _ClassVar[SlotBooking.Kind]
    KIND_UNSPECIFIED: SlotBooking.Kind
    BOOK: SlotBooking.Kind
    CANCEL: SlotBooking.Kind
    BOOKING_ID_FIELD_NUMBER: _ClassVar[int]
    KIND_FIELD_NUMBER: _ClassVar[int]
    VERTIPORT_ID_FIELD_NUMBER: _ClassVar[int]
    PAD_ID_FIELD_NUMBER: _ClassVar[int]
    SLOT_ID_FIELD_NUMBER: _ClassVar[int]
    DRONE_ID_FIELD_NUMBER: _ClassVar[int]
    WINDOW_START_FIELD_NUMBER: _ClassVar[int]
    WINDOW_END_FIELD_NUMBER: _ClassVar[int]
    ARRIVE_AT_FIELD_NUMBER: _ClassVar[int]
    SENT_AT_FIELD_NUMBER: _ClassVar[int]
    booking_id: str
    kind: SlotBooking.Kind
    vertiport_id: str
    pad_id: str
    slot_id: str
    drone_id: str
    window_start: float
    window_end: float
    arrive_at: float
    sent_at: float
    def __init__(self, booking_id: _Optional[str] = ..., kind: _Optional[_Union[SlotBooking.Kind, str]] = ..., vertiport_id: _Optional[str] = ..., pad_id: _Optional[str] = ..., slot_id: _Optional[str] = ..., drone_id: _Optional[str] = ..., window_start: _Optional[float] = ..., window_end: _Optional[float] = ..., arrive_at: _Optional[float] = ..., sent_at: _Optional[float] = ...) -> None: ...

class BookingUpdate(_message.Message):
    __slots__ = ("booking_id", "vertiport_id", "slot_id", "drone_id", "status", "reason", "reported_at")
    class Status(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
        __slots__ = ()
        STATUS_UNSPECIFIED: _ClassVar[BookingUpdate.Status]
        ACCEPTED: _ClassVar[BookingUpdate.Status]
        REJECTED: _ClassVar[BookingUpdate.Status]
        CANCELLED: _ClassVar[BookingUpdate.Status]
        COMPLETED: _ClassVar[BookingUpdate.Status]
    STATUS_UNSPECIFIED: BookingUpdate.Status
    ACCEPTED: BookingUpdate.Status
    REJECTED: BookingUpdate.Status
    CANCELLED: BookingUpdate.Status
    COMPLETED: BookingUpdate.Status
    BOOKING_ID_FIELD_NUMBER: _ClassVar[int]
    VERTIPORT_ID_FIELD_NUMBER: _ClassVar[int]
    SLOT_ID_FIELD_NUMBER: _ClassVar[int]
    DRONE_ID_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    REPORTED_AT_FIELD_NUMBER: _ClassVar[int]
    booking_id: str
    vertiport_id: str
    slot_id: str
    drone_id: str
    status: BookingUpdate.Status
    reason: str
    reported_at: float
    def __init__(self, booking_id: _Optional[str] = ..., vertiport_id: _Optional[str] = ..., slot_id: _Optional[str] = ..., drone_id: _Optional[str] = ..., status: _Optional[_Union[BookingUpdate.Status, str]] = ..., reason: _Optional[str] = ..., reported_at: _Optional[float] = ...) -> None: ...

class AckReply(_message.Message):
    __slots__ = ("ok", "message")
    OK_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    ok: bool
    message: str
    def __init__(self, ok: _Optional[bool] = ..., message: _Optional[str] = ...) -> None: ...

class StatusRequest(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class ServiceStatus(_message.Message):
    __slots__ = ("auto_replan", "drone_nodes", "drones_reachable", "vertiport_nodes", "commands_sent", "commands_acked", "bookings_sent", "bookings_rejected", "plans_run", "rtt_p50_ms", "rtt_p95_ms", "last_plan_json", "server_time", "plan_batch", "replan_interval_s")
    AUTO_REPLAN_FIELD_NUMBER: _ClassVar[int]
    DRONE_NODES_FIELD_NUMBER: _ClassVar[int]
    DRONES_REACHABLE_FIELD_NUMBER: _ClassVar[int]
    VERTIPORT_NODES_FIELD_NUMBER: _ClassVar[int]
    COMMANDS_SENT_FIELD_NUMBER: _ClassVar[int]
    COMMANDS_ACKED_FIELD_NUMBER: _ClassVar[int]
    BOOKINGS_SENT_FIELD_NUMBER: _ClassVar[int]
    BOOKINGS_REJECTED_FIELD_NUMBER: _ClassVar[int]
    PLANS_RUN_FIELD_NUMBER: _ClassVar[int]
    RTT_P50_MS_FIELD_NUMBER: _ClassVar[int]
    RTT_P95_MS_FIELD_NUMBER: _ClassVar[int]
    LAST_PLAN_JSON_FIELD_NUMBER: _ClassVar[int]
    SERVER_TIME_FIELD_NUMBER: _ClassVar[int]
    PLAN_BATCH_FIELD_NUMBER: _ClassVar[int]
    REPLAN_INTERVAL_S_FIELD_NUMBER: _ClassVar[int]
    auto_replan: bool
    drone_nodes: int
    drones_reachable: int
    vertiport_nodes: int
    commands_sent: int
    commands_acked: int
    bookings_sent: int
    bookings_rejected: int
    plans_run: int
    rtt_p50_ms: float
    rtt_p95_ms: float
    last_plan_json: str
    server_time: float
    plan_batch: int
    replan_interval_s: float
    def __init__(self, auto_replan: _Optional[bool] = ..., drone_nodes: _Optional[int] = ..., drones_reachable: _Optional[int] = ..., vertiport_nodes: _Optional[int] = ..., commands_sent: _Optional[int] = ..., commands_acked: _Optional[int] = ..., bookings_sent: _Optional[int] = ..., bookings_rejected: _Optional[int] = ..., plans_run: _Optional[int] = ..., rtt_p50_ms: _Optional[float] = ..., rtt_p95_ms: _Optional[float] = ..., last_plan_json: _Optional[str] = ..., server_time: _Optional[float] = ..., plan_batch: _Optional[int] = ..., replan_interval_s: _Optional[float] = ...) -> None: ...

class ReplanRequest(_message.Message):
    __slots__ = ("all_active", "reason")
    ALL_ACTIVE_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    all_active: bool
    reason: str
    def __init__(self, all_active: _Optional[bool] = ..., reason: _Optional[str] = ...) -> None: ...

class ReplanReply(_message.Message):
    __slots__ = ("ok", "message", "plan_json")
    OK_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    PLAN_JSON_FIELD_NUMBER: _ClassVar[int]
    ok: bool
    message: str
    plan_json: str
    def __init__(self, ok: _Optional[bool] = ..., message: _Optional[str] = ..., plan_json: _Optional[str] = ...) -> None: ...

class AutoReplanRequest(_message.Message):
    __slots__ = ("enabled",)
    ENABLED_FIELD_NUMBER: _ClassVar[int]
    enabled: bool
    def __init__(self, enabled: _Optional[bool] = ...) -> None: ...

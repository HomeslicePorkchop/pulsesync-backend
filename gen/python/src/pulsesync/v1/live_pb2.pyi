from pulsesync.v1 import alert_pb2 as _alert_pb2
from pulsesync.v1 import device_status_pb2 as _device_status_pb2
from pulsesync.v1 import telemetry_pb2 as _telemetry_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class LiveRequest(_message.Message):
    __slots__ = ("auth", "subscribe")
    AUTH_FIELD_NUMBER: _ClassVar[int]
    SUBSCRIBE_FIELD_NUMBER: _ClassVar[int]
    auth: LiveAuth
    subscribe: LiveSubscribe
    def __init__(self, auth: _Optional[_Union[LiveAuth, _Mapping]] = ..., subscribe: _Optional[_Union[LiveSubscribe, _Mapping]] = ...) -> None: ...

class LiveAuth(_message.Message):
    __slots__ = ("token",)
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    token: str
    def __init__(self, token: _Optional[str] = ...) -> None: ...

class LiveSubscribe(_message.Message):
    __slots__ = ("patient_ids", "wards")
    PATIENT_IDS_FIELD_NUMBER: _ClassVar[int]
    WARDS_FIELD_NUMBER: _ClassVar[int]
    patient_ids: _containers.RepeatedScalarFieldContainer[str]
    wards: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, patient_ids: _Optional[_Iterable[str]] = ..., wards: _Optional[_Iterable[str]] = ...) -> None: ...

class LiveEvent(_message.Message):
    __slots__ = ("telemetry", "alert", "device_status", "subscribed", "alert_cleared")
    TELEMETRY_FIELD_NUMBER: _ClassVar[int]
    ALERT_FIELD_NUMBER: _ClassVar[int]
    DEVICE_STATUS_FIELD_NUMBER: _ClassVar[int]
    SUBSCRIBED_FIELD_NUMBER: _ClassVar[int]
    ALERT_CLEARED_FIELD_NUMBER: _ClassVar[int]
    telemetry: _telemetry_pb2.TelemetryFrame
    alert: _alert_pb2.Alert
    device_status: _device_status_pb2.DeviceStatus
    subscribed: LiveSubscribed
    alert_cleared: _alert_pb2.AlertCleared
    def __init__(self, telemetry: _Optional[_Union[_telemetry_pb2.TelemetryFrame, _Mapping]] = ..., alert: _Optional[_Union[_alert_pb2.Alert, _Mapping]] = ..., device_status: _Optional[_Union[_device_status_pb2.DeviceStatus, _Mapping]] = ..., subscribed: _Optional[_Union[LiveSubscribed, _Mapping]] = ..., alert_cleared: _Optional[_Union[_alert_pb2.AlertCleared, _Mapping]] = ...) -> None: ...

class LiveSubscribed(_message.Message):
    __slots__ = ("patient_ids", "open_alerts", "more")
    PATIENT_IDS_FIELD_NUMBER: _ClassVar[int]
    OPEN_ALERTS_FIELD_NUMBER: _ClassVar[int]
    MORE_FIELD_NUMBER: _ClassVar[int]
    patient_ids: _containers.RepeatedScalarFieldContainer[str]
    open_alerts: _containers.RepeatedCompositeFieldContainer[_alert_pb2.Alert]
    more: bool
    def __init__(self, patient_ids: _Optional[_Iterable[str]] = ..., open_alerts: _Optional[_Iterable[_Union[_alert_pb2.Alert, _Mapping]]] = ..., more: _Optional[bool] = ...) -> None: ...

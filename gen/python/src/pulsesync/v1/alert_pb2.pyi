import datetime

from google.protobuf import duration_pb2 as _duration_pb2
from google.protobuf import timestamp_pb2 as _timestamp_pb2
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class Metric(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    METRIC_UNSPECIFIED: _ClassVar[Metric]
    METRIC_HEART_RATE: _ClassVar[Metric]
    METRIC_SPO2: _ClassVar[Metric]
    METRIC_TEMPERATURE: _ClassVar[Metric]
    METRIC_DEVICE_CONNECTION: _ClassVar[Metric]

class Severity(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    SEVERITY_UNSPECIFIED: _ClassVar[Severity]
    SEVERITY_WARNING: _ClassVar[Severity]
    SEVERITY_CRITICAL: _ClassVar[Severity]
METRIC_UNSPECIFIED: Metric
METRIC_HEART_RATE: Metric
METRIC_SPO2: Metric
METRIC_TEMPERATURE: Metric
METRIC_DEVICE_CONNECTION: Metric
SEVERITY_UNSPECIFIED: Severity
SEVERITY_WARNING: Severity
SEVERITY_CRITICAL: Severity

class Alert(_message.Message):
    __slots__ = ("alert_id", "patient_id", "metric", "value", "threshold", "severity", "window", "hops", "mac")
    ALERT_ID_FIELD_NUMBER: _ClassVar[int]
    PATIENT_ID_FIELD_NUMBER: _ClassVar[int]
    METRIC_FIELD_NUMBER: _ClassVar[int]
    VALUE_FIELD_NUMBER: _ClassVar[int]
    THRESHOLD_FIELD_NUMBER: _ClassVar[int]
    SEVERITY_FIELD_NUMBER: _ClassVar[int]
    WINDOW_FIELD_NUMBER: _ClassVar[int]
    HOPS_FIELD_NUMBER: _ClassVar[int]
    MAC_FIELD_NUMBER: _ClassVar[int]
    alert_id: str
    patient_id: str
    metric: Metric
    value: float
    threshold: float
    severity: Severity
    window: _duration_pb2.Duration
    hops: HopTimestamps
    mac: bytes
    def __init__(self, alert_id: _Optional[str] = ..., patient_id: _Optional[str] = ..., metric: _Optional[_Union[Metric, str]] = ..., value: _Optional[float] = ..., threshold: _Optional[float] = ..., severity: _Optional[_Union[Severity, str]] = ..., window: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping]] = ..., hops: _Optional[_Union[HopTimestamps, _Mapping]] = ..., mac: _Optional[bytes] = ...) -> None: ...

class AlertCleared(_message.Message):
    __slots__ = ("alert_id", "patient_id", "metric", "severity", "window", "cleared_at")
    ALERT_ID_FIELD_NUMBER: _ClassVar[int]
    PATIENT_ID_FIELD_NUMBER: _ClassVar[int]
    METRIC_FIELD_NUMBER: _ClassVar[int]
    SEVERITY_FIELD_NUMBER: _ClassVar[int]
    WINDOW_FIELD_NUMBER: _ClassVar[int]
    CLEARED_AT_FIELD_NUMBER: _ClassVar[int]
    alert_id: str
    patient_id: str
    metric: Metric
    severity: Severity
    window: _duration_pb2.Duration
    cleared_at: _timestamp_pb2.Timestamp
    def __init__(self, alert_id: _Optional[str] = ..., patient_id: _Optional[str] = ..., metric: _Optional[_Union[Metric, str]] = ..., severity: _Optional[_Union[Severity, str]] = ..., window: _Optional[_Union[datetime.timedelta, _duration_pb2.Duration, _Mapping]] = ..., cleared_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ...) -> None: ...

class HopTimestamps(_message.Message):
    __slots__ = ("sent_at", "ingested_at", "consumed_at", "detected_at", "dispatched_at", "received_at")
    SENT_AT_FIELD_NUMBER: _ClassVar[int]
    INGESTED_AT_FIELD_NUMBER: _ClassVar[int]
    CONSUMED_AT_FIELD_NUMBER: _ClassVar[int]
    DETECTED_AT_FIELD_NUMBER: _ClassVar[int]
    DISPATCHED_AT_FIELD_NUMBER: _ClassVar[int]
    RECEIVED_AT_FIELD_NUMBER: _ClassVar[int]
    sent_at: _timestamp_pb2.Timestamp
    ingested_at: _timestamp_pb2.Timestamp
    consumed_at: _timestamp_pb2.Timestamp
    detected_at: _timestamp_pb2.Timestamp
    dispatched_at: _timestamp_pb2.Timestamp
    received_at: _timestamp_pb2.Timestamp
    def __init__(self, sent_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., ingested_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., consumed_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., detected_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., dispatched_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., received_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ...) -> None: ...

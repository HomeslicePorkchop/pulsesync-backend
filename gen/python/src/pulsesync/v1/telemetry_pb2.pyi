import datetime

from google.protobuf import timestamp_pb2 as _timestamp_pb2
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class TelemetryFrame(_message.Message):
    __slots__ = ("device_id", "patient_id", "seq", "heart_rate_bpm", "spo2_percent", "temperature_celsius", "sent_at", "ingested_at")
    DEVICE_ID_FIELD_NUMBER: _ClassVar[int]
    PATIENT_ID_FIELD_NUMBER: _ClassVar[int]
    SEQ_FIELD_NUMBER: _ClassVar[int]
    HEART_RATE_BPM_FIELD_NUMBER: _ClassVar[int]
    SPO2_PERCENT_FIELD_NUMBER: _ClassVar[int]
    TEMPERATURE_CELSIUS_FIELD_NUMBER: _ClassVar[int]
    SENT_AT_FIELD_NUMBER: _ClassVar[int]
    INGESTED_AT_FIELD_NUMBER: _ClassVar[int]
    device_id: str
    patient_id: str
    seq: int
    heart_rate_bpm: float
    spo2_percent: float
    temperature_celsius: float
    sent_at: _timestamp_pb2.Timestamp
    ingested_at: _timestamp_pb2.Timestamp
    def __init__(self, device_id: _Optional[str] = ..., patient_id: _Optional[str] = ..., seq: _Optional[int] = ..., heart_rate_bpm: _Optional[float] = ..., spo2_percent: _Optional[float] = ..., temperature_celsius: _Optional[float] = ..., sent_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., ingested_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ...) -> None: ...

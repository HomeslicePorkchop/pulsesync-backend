// This is a generated file - do not edit.
//
// Generated from pulsesync/v1/telemetry.proto.

// @dart = 3.3

// ignore_for_file: annotate_overrides, camel_case_types, comment_references
// ignore_for_file: constant_identifier_names
// ignore_for_file: curly_braces_in_flow_control_structures
// ignore_for_file: deprecated_member_use_from_same_package, library_prefixes
// ignore_for_file: non_constant_identifier_names, prefer_relative_imports
// ignore_for_file: unused_import

import 'dart:convert' as $convert;
import 'dart:core' as $core;
import 'dart:typed_data' as $typed_data;

@$core.Deprecated('Use telemetryFrameDescriptor instead')
const TelemetryFrame$json = {
  '1': 'TelemetryFrame',
  '2': [
    {'1': 'device_id', '3': 1, '4': 1, '5': 9, '10': 'deviceId'},
    {'1': 'patient_id', '3': 2, '4': 1, '5': 9, '10': 'patientId'},
    {'1': 'seq', '3': 3, '4': 1, '5': 13, '10': 'seq'},
    {
      '1': 'heart_rate_bpm',
      '3': 4,
      '4': 1,
      '5': 1,
      '9': 0,
      '10': 'heartRateBpm',
      '17': true
    },
    {
      '1': 'spo2_percent',
      '3': 5,
      '4': 1,
      '5': 1,
      '9': 1,
      '10': 'spo2Percent',
      '17': true
    },
    {
      '1': 'temperature_celsius',
      '3': 6,
      '4': 1,
      '5': 1,
      '9': 2,
      '10': 'temperatureCelsius',
      '17': true
    },
    {
      '1': 'sent_at',
      '3': 7,
      '4': 1,
      '5': 11,
      '6': '.google.protobuf.Timestamp',
      '10': 'sentAt'
    },
    {
      '1': 'ingested_at',
      '3': 8,
      '4': 1,
      '5': 11,
      '6': '.google.protobuf.Timestamp',
      '10': 'ingestedAt'
    },
  ],
  '8': [
    {'1': '_heart_rate_bpm'},
    {'1': '_spo2_percent'},
    {'1': '_temperature_celsius'},
  ],
};

/// Descriptor for `TelemetryFrame`. Decode as a `google.protobuf.DescriptorProto`.
final $typed_data.Uint8List telemetryFrameDescriptor = $convert.base64Decode(
    'Cg5UZWxlbWV0cnlGcmFtZRIbCglkZXZpY2VfaWQYASABKAlSCGRldmljZUlkEh0KCnBhdGllbn'
    'RfaWQYAiABKAlSCXBhdGllbnRJZBIQCgNzZXEYAyABKA1SA3NlcRIpCg5oZWFydF9yYXRlX2Jw'
    'bRgEIAEoAUgAUgxoZWFydFJhdGVCcG2IAQESJgoMc3BvMl9wZXJjZW50GAUgASgBSAFSC3Nwbz'
    'JQZXJjZW50iAEBEjQKE3RlbXBlcmF0dXJlX2NlbHNpdXMYBiABKAFIAlISdGVtcGVyYXR1cmVD'
    'ZWxzaXVziAEBEjMKB3NlbnRfYXQYByABKAsyGi5nb29nbGUucHJvdG9idWYuVGltZXN0YW1wUg'
    'ZzZW50QXQSOwoLaW5nZXN0ZWRfYXQYCCABKAsyGi5nb29nbGUucHJvdG9idWYuVGltZXN0YW1w'
    'Ugppbmdlc3RlZEF0QhEKD19oZWFydF9yYXRlX2JwbUIPCg1fc3BvMl9wZXJjZW50QhYKFF90ZW'
    '1wZXJhdHVyZV9jZWxzaXVz');

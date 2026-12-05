// This is a generated file - do not edit.
//
// Generated from pulsesync/v1/alert.proto.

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

@$core.Deprecated('Use metricDescriptor instead')
const Metric$json = {
  '1': 'Metric',
  '2': [
    {'1': 'METRIC_UNSPECIFIED', '2': 0},
    {'1': 'METRIC_HEART_RATE', '2': 1},
    {'1': 'METRIC_SPO2', '2': 2},
    {'1': 'METRIC_TEMPERATURE', '2': 3},
    {'1': 'METRIC_DEVICE_CONNECTION', '2': 4},
  ],
};

/// Descriptor for `Metric`. Decode as a `google.protobuf.EnumDescriptorProto`.
final $typed_data.Uint8List metricDescriptor = $convert.base64Decode(
    'CgZNZXRyaWMSFgoSTUVUUklDX1VOU1BFQ0lGSUVEEAASFQoRTUVUUklDX0hFQVJUX1JBVEUQAR'
    'IPCgtNRVRSSUNfU1BPMhACEhYKEk1FVFJJQ19URU1QRVJBVFVSRRADEhwKGE1FVFJJQ19ERVZJ'
    'Q0VfQ09OTkVDVElPThAE');

@$core.Deprecated('Use severityDescriptor instead')
const Severity$json = {
  '1': 'Severity',
  '2': [
    {'1': 'SEVERITY_UNSPECIFIED', '2': 0},
    {'1': 'SEVERITY_WARNING', '2': 1},
    {'1': 'SEVERITY_CRITICAL', '2': 2},
  ],
};

/// Descriptor for `Severity`. Decode as a `google.protobuf.EnumDescriptorProto`.
final $typed_data.Uint8List severityDescriptor = $convert.base64Decode(
    'CghTZXZlcml0eRIYChRTRVZFUklUWV9VTlNQRUNJRklFRBAAEhQKEFNFVkVSSVRZX1dBUk5JTk'
    'cQARIVChFTRVZFUklUWV9DUklUSUNBTBAC');

@$core.Deprecated('Use alertDescriptor instead')
const Alert$json = {
  '1': 'Alert',
  '2': [
    {'1': 'alert_id', '3': 1, '4': 1, '5': 9, '10': 'alertId'},
    {'1': 'patient_id', '3': 2, '4': 1, '5': 9, '10': 'patientId'},
    {
      '1': 'metric',
      '3': 3,
      '4': 1,
      '5': 14,
      '6': '.pulsesync.v1.Metric',
      '10': 'metric'
    },
    {'1': 'value', '3': 4, '4': 1, '5': 1, '10': 'value'},
    {'1': 'threshold', '3': 5, '4': 1, '5': 1, '10': 'threshold'},
    {
      '1': 'severity',
      '3': 6,
      '4': 1,
      '5': 14,
      '6': '.pulsesync.v1.Severity',
      '10': 'severity'
    },
    {
      '1': 'window',
      '3': 7,
      '4': 1,
      '5': 11,
      '6': '.google.protobuf.Duration',
      '10': 'window'
    },
    {
      '1': 'hops',
      '3': 8,
      '4': 1,
      '5': 11,
      '6': '.pulsesync.v1.HopTimestamps',
      '10': 'hops'
    },
    {'1': 'mac', '3': 9, '4': 1, '5': 12, '10': 'mac'},
  ],
};

/// Descriptor for `Alert`. Decode as a `google.protobuf.DescriptorProto`.
final $typed_data.Uint8List alertDescriptor = $convert.base64Decode(
    'CgVBbGVydBIZCghhbGVydF9pZBgBIAEoCVIHYWxlcnRJZBIdCgpwYXRpZW50X2lkGAIgASgJUg'
    'lwYXRpZW50SWQSLAoGbWV0cmljGAMgASgOMhQucHVsc2VzeW5jLnYxLk1ldHJpY1IGbWV0cmlj'
    'EhQKBXZhbHVlGAQgASgBUgV2YWx1ZRIcCgl0aHJlc2hvbGQYBSABKAFSCXRocmVzaG9sZBIyCg'
    'hzZXZlcml0eRgGIAEoDjIWLnB1bHNlc3luYy52MS5TZXZlcml0eVIIc2V2ZXJpdHkSMQoGd2lu'
    'ZG93GAcgASgLMhkuZ29vZ2xlLnByb3RvYnVmLkR1cmF0aW9uUgZ3aW5kb3cSLwoEaG9wcxgIIA'
    'EoCzIbLnB1bHNlc3luYy52MS5Ib3BUaW1lc3RhbXBzUgRob3BzEhAKA21hYxgJIAEoDFIDbWFj');

@$core.Deprecated('Use alertClearedDescriptor instead')
const AlertCleared$json = {
  '1': 'AlertCleared',
  '2': [
    {'1': 'alert_id', '3': 1, '4': 1, '5': 9, '10': 'alertId'},
    {'1': 'patient_id', '3': 2, '4': 1, '5': 9, '10': 'patientId'},
    {
      '1': 'metric',
      '3': 3,
      '4': 1,
      '5': 14,
      '6': '.pulsesync.v1.Metric',
      '10': 'metric'
    },
    {
      '1': 'severity',
      '3': 4,
      '4': 1,
      '5': 14,
      '6': '.pulsesync.v1.Severity',
      '10': 'severity'
    },
    {
      '1': 'window',
      '3': 5,
      '4': 1,
      '5': 11,
      '6': '.google.protobuf.Duration',
      '10': 'window'
    },
    {
      '1': 'cleared_at',
      '3': 6,
      '4': 1,
      '5': 11,
      '6': '.google.protobuf.Timestamp',
      '10': 'clearedAt'
    },
  ],
};

/// Descriptor for `AlertCleared`. Decode as a `google.protobuf.DescriptorProto`.
final $typed_data.Uint8List alertClearedDescriptor = $convert.base64Decode(
    'CgxBbGVydENsZWFyZWQSGQoIYWxlcnRfaWQYASABKAlSB2FsZXJ0SWQSHQoKcGF0aWVudF9pZB'
    'gCIAEoCVIJcGF0aWVudElkEiwKBm1ldHJpYxgDIAEoDjIULnB1bHNlc3luYy52MS5NZXRyaWNS'
    'Bm1ldHJpYxIyCghzZXZlcml0eRgEIAEoDjIWLnB1bHNlc3luYy52MS5TZXZlcml0eVIIc2V2ZX'
    'JpdHkSMQoGd2luZG93GAUgASgLMhkuZ29vZ2xlLnByb3RvYnVmLkR1cmF0aW9uUgZ3aW5kb3cS'
    'OQoKY2xlYXJlZF9hdBgGIAEoCzIaLmdvb2dsZS5wcm90b2J1Zi5UaW1lc3RhbXBSCWNsZWFyZW'
    'RBdA==');

@$core.Deprecated('Use hopTimestampsDescriptor instead')
const HopTimestamps$json = {
  '1': 'HopTimestamps',
  '2': [
    {
      '1': 'sent_at',
      '3': 1,
      '4': 1,
      '5': 11,
      '6': '.google.protobuf.Timestamp',
      '10': 'sentAt'
    },
    {
      '1': 'ingested_at',
      '3': 2,
      '4': 1,
      '5': 11,
      '6': '.google.protobuf.Timestamp',
      '10': 'ingestedAt'
    },
    {
      '1': 'consumed_at',
      '3': 3,
      '4': 1,
      '5': 11,
      '6': '.google.protobuf.Timestamp',
      '10': 'consumedAt'
    },
    {
      '1': 'detected_at',
      '3': 4,
      '4': 1,
      '5': 11,
      '6': '.google.protobuf.Timestamp',
      '10': 'detectedAt'
    },
    {
      '1': 'dispatched_at',
      '3': 5,
      '4': 1,
      '5': 11,
      '6': '.google.protobuf.Timestamp',
      '10': 'dispatchedAt'
    },
    {
      '1': 'received_at',
      '3': 6,
      '4': 1,
      '5': 11,
      '6': '.google.protobuf.Timestamp',
      '10': 'receivedAt'
    },
  ],
};

/// Descriptor for `HopTimestamps`. Decode as a `google.protobuf.DescriptorProto`.
final $typed_data.Uint8List hopTimestampsDescriptor = $convert.base64Decode(
    'Cg1Ib3BUaW1lc3RhbXBzEjMKB3NlbnRfYXQYASABKAsyGi5nb29nbGUucHJvdG9idWYuVGltZX'
    'N0YW1wUgZzZW50QXQSOwoLaW5nZXN0ZWRfYXQYAiABKAsyGi5nb29nbGUucHJvdG9idWYuVGlt'
    'ZXN0YW1wUgppbmdlc3RlZEF0EjsKC2NvbnN1bWVkX2F0GAMgASgLMhouZ29vZ2xlLnByb3RvYn'
    'VmLlRpbWVzdGFtcFIKY29uc3VtZWRBdBI7CgtkZXRlY3RlZF9hdBgEIAEoCzIaLmdvb2dsZS5w'
    'cm90b2J1Zi5UaW1lc3RhbXBSCmRldGVjdGVkQXQSPwoNZGlzcGF0Y2hlZF9hdBgFIAEoCzIaLm'
    'dvb2dsZS5wcm90b2J1Zi5UaW1lc3RhbXBSDGRpc3BhdGNoZWRBdBI7CgtyZWNlaXZlZF9hdBgG'
    'IAEoCzIaLmdvb2dsZS5wcm90b2J1Zi5UaW1lc3RhbXBSCnJlY2VpdmVkQXQ=');

// This is a generated file - do not edit.
//
// Generated from pulsesync/v1/live.proto.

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

@$core.Deprecated('Use liveRequestDescriptor instead')
const LiveRequest$json = {
  '1': 'LiveRequest',
  '2': [
    {
      '1': 'auth',
      '3': 1,
      '4': 1,
      '5': 11,
      '6': '.pulsesync.v1.LiveAuth',
      '9': 0,
      '10': 'auth'
    },
    {
      '1': 'subscribe',
      '3': 2,
      '4': 1,
      '5': 11,
      '6': '.pulsesync.v1.LiveSubscribe',
      '9': 0,
      '10': 'subscribe'
    },
  ],
  '8': [
    {'1': 'request'},
  ],
};

/// Descriptor for `LiveRequest`. Decode as a `google.protobuf.DescriptorProto`.
final $typed_data.Uint8List liveRequestDescriptor = $convert.base64Decode(
    'CgtMaXZlUmVxdWVzdBIsCgRhdXRoGAEgASgLMhYucHVsc2VzeW5jLnYxLkxpdmVBdXRoSABSBG'
    'F1dGgSOwoJc3Vic2NyaWJlGAIgASgLMhsucHVsc2VzeW5jLnYxLkxpdmVTdWJzY3JpYmVIAFIJ'
    'c3Vic2NyaWJlQgkKB3JlcXVlc3Q=');

@$core.Deprecated('Use liveAuthDescriptor instead')
const LiveAuth$json = {
  '1': 'LiveAuth',
  '2': [
    {'1': 'token', '3': 1, '4': 1, '5': 9, '10': 'token'},
  ],
};

/// Descriptor for `LiveAuth`. Decode as a `google.protobuf.DescriptorProto`.
final $typed_data.Uint8List liveAuthDescriptor =
    $convert.base64Decode('CghMaXZlQXV0aBIUCgV0b2tlbhgBIAEoCVIFdG9rZW4=');

@$core.Deprecated('Use liveSubscribeDescriptor instead')
const LiveSubscribe$json = {
  '1': 'LiveSubscribe',
  '2': [
    {'1': 'patient_ids', '3': 1, '4': 3, '5': 9, '10': 'patientIds'},
    {'1': 'wards', '3': 2, '4': 3, '5': 9, '10': 'wards'},
  ],
};

/// Descriptor for `LiveSubscribe`. Decode as a `google.protobuf.DescriptorProto`.
final $typed_data.Uint8List liveSubscribeDescriptor = $convert.base64Decode(
    'Cg1MaXZlU3Vic2NyaWJlEh8KC3BhdGllbnRfaWRzGAEgAygJUgpwYXRpZW50SWRzEhQKBXdhcm'
    'RzGAIgAygJUgV3YXJkcw==');

@$core.Deprecated('Use liveEventDescriptor instead')
const LiveEvent$json = {
  '1': 'LiveEvent',
  '2': [
    {
      '1': 'telemetry',
      '3': 1,
      '4': 1,
      '5': 11,
      '6': '.pulsesync.v1.TelemetryFrame',
      '9': 0,
      '10': 'telemetry'
    },
    {
      '1': 'alert',
      '3': 2,
      '4': 1,
      '5': 11,
      '6': '.pulsesync.v1.Alert',
      '9': 0,
      '10': 'alert'
    },
    {
      '1': 'device_status',
      '3': 3,
      '4': 1,
      '5': 11,
      '6': '.pulsesync.v1.DeviceStatus',
      '9': 0,
      '10': 'deviceStatus'
    },
    {
      '1': 'subscribed',
      '3': 4,
      '4': 1,
      '5': 11,
      '6': '.pulsesync.v1.LiveSubscribed',
      '9': 0,
      '10': 'subscribed'
    },
    {
      '1': 'alert_cleared',
      '3': 5,
      '4': 1,
      '5': 11,
      '6': '.pulsesync.v1.AlertCleared',
      '9': 0,
      '10': 'alertCleared'
    },
  ],
  '8': [
    {'1': 'event'},
  ],
};

/// Descriptor for `LiveEvent`. Decode as a `google.protobuf.DescriptorProto`.
final $typed_data.Uint8List liveEventDescriptor = $convert.base64Decode(
    'CglMaXZlRXZlbnQSPAoJdGVsZW1ldHJ5GAEgASgLMhwucHVsc2VzeW5jLnYxLlRlbGVtZXRyeU'
    'ZyYW1lSABSCXRlbGVtZXRyeRIrCgVhbGVydBgCIAEoCzITLnB1bHNlc3luYy52MS5BbGVydEgA'
    'UgVhbGVydBJBCg1kZXZpY2Vfc3RhdHVzGAMgASgLMhoucHVsc2VzeW5jLnYxLkRldmljZVN0YX'
    'R1c0gAUgxkZXZpY2VTdGF0dXMSPgoKc3Vic2NyaWJlZBgEIAEoCzIcLnB1bHNlc3luYy52MS5M'
    'aXZlU3Vic2NyaWJlZEgAUgpzdWJzY3JpYmVkEkEKDWFsZXJ0X2NsZWFyZWQYBSABKAsyGi5wdW'
    'xzZXN5bmMudjEuQWxlcnRDbGVhcmVkSABSDGFsZXJ0Q2xlYXJlZEIHCgVldmVudA==');

@$core.Deprecated('Use liveSubscribedDescriptor instead')
const LiveSubscribed$json = {
  '1': 'LiveSubscribed',
  '2': [
    {'1': 'patient_ids', '3': 1, '4': 3, '5': 9, '10': 'patientIds'},
    {
      '1': 'open_alerts',
      '3': 2,
      '4': 3,
      '5': 11,
      '6': '.pulsesync.v1.Alert',
      '10': 'openAlerts'
    },
    {'1': 'more', '3': 3, '4': 1, '5': 8, '10': 'more'},
  ],
};

/// Descriptor for `LiveSubscribed`. Decode as a `google.protobuf.DescriptorProto`.
final $typed_data.Uint8List liveSubscribedDescriptor = $convert.base64Decode(
    'Cg5MaXZlU3Vic2NyaWJlZBIfCgtwYXRpZW50X2lkcxgBIAMoCVIKcGF0aWVudElkcxI0CgtvcG'
    'VuX2FsZXJ0cxgCIAMoCzITLnB1bHNlc3luYy52MS5BbGVydFIKb3BlbkFsZXJ0cxISCgRtb3Jl'
    'GAMgASgIUgRtb3Jl');

// This is a generated file - do not edit.
//
// Generated from pulsesync/v1/alert.proto.

// @dart = 3.3

// ignore_for_file: annotate_overrides, camel_case_types, comment_references
// ignore_for_file: constant_identifier_names
// ignore_for_file: curly_braces_in_flow_control_structures
// ignore_for_file: deprecated_member_use_from_same_package, library_prefixes
// ignore_for_file: non_constant_identifier_names, prefer_relative_imports

import 'dart:core' as $core;

import 'package:protobuf/protobuf.dart' as $pb;

/// Metric identifies which vital an alert is about.
class Metric extends $pb.ProtobufEnum {
  static const Metric METRIC_UNSPECIFIED =
      Metric._(0, _omitEnumNames ? '' : 'METRIC_UNSPECIFIED');
  static const Metric METRIC_HEART_RATE =
      Metric._(1, _omitEnumNames ? '' : 'METRIC_HEART_RATE');
  static const Metric METRIC_SPO2 =
      Metric._(2, _omitEnumNames ? '' : 'METRIC_SPO2');
  static const Metric METRIC_TEMPERATURE =
      Metric._(3, _omitEnumNames ? '' : 'METRIC_TEMPERATURE');

  /// The patient's device stopped sending: no frame within the heartbeat
  /// timeout (WORKERS_HEARTBEAT_TIMEOUT). Its value is how long the device had
  /// been silent, and its threshold the timeout, both in seconds. The alert
  /// clears when the device sends again.
  static const Metric METRIC_DEVICE_CONNECTION =
      Metric._(4, _omitEnumNames ? '' : 'METRIC_DEVICE_CONNECTION');

  static const $core.List<Metric> values = <Metric>[
    METRIC_UNSPECIFIED,
    METRIC_HEART_RATE,
    METRIC_SPO2,
    METRIC_TEMPERATURE,
    METRIC_DEVICE_CONNECTION,
  ];

  static final $core.List<Metric?> _byValue =
      $pb.ProtobufEnum.$_initByValueList(values, 4);
  static Metric? valueOf($core.int value) =>
      value < 0 || value >= _byValue.length ? null : _byValue[value];

  const Metric._(super.value, super.name);
}

/// Severity of an alert.
class Severity extends $pb.ProtobufEnum {
  static const Severity SEVERITY_UNSPECIFIED =
      Severity._(0, _omitEnumNames ? '' : 'SEVERITY_UNSPECIFIED');
  static const Severity SEVERITY_WARNING =
      Severity._(1, _omitEnumNames ? '' : 'SEVERITY_WARNING');
  static const Severity SEVERITY_CRITICAL =
      Severity._(2, _omitEnumNames ? '' : 'SEVERITY_CRITICAL');

  static const $core.List<Severity> values = <Severity>[
    SEVERITY_UNSPECIFIED,
    SEVERITY_WARNING,
    SEVERITY_CRITICAL,
  ];

  static final $core.List<Severity?> _byValue =
      $pb.ProtobufEnum.$_initByValueList(values, 2);
  static Severity? valueOf($core.int value) =>
      value < 0 || value >= _byValue.length ? null : _byValue[value];

  const Severity._(super.value, super.name);
}

const $core.bool _omitEnumNames =
    $core.bool.fromEnvironment('protobuf.omit_enum_names');

// This is a generated file - do not edit.
//
// Generated from pulsesync/v1/device_status.proto.

// @dart = 3.3

// ignore_for_file: annotate_overrides, camel_case_types, comment_references
// ignore_for_file: constant_identifier_names
// ignore_for_file: curly_braces_in_flow_control_structures
// ignore_for_file: deprecated_member_use_from_same_package, library_prefixes
// ignore_for_file: non_constant_identifier_names, prefer_relative_imports

import 'dart:core' as $core;

import 'package:protobuf/protobuf.dart' as $pb;

/// DeviceState is whether a device is currently sending telemetry.
class DeviceState extends $pb.ProtobufEnum {
  static const DeviceState DEVICE_STATE_UNSPECIFIED =
      DeviceState._(0, _omitEnumNames ? '' : 'DEVICE_STATE_UNSPECIFIED');
  static const DeviceState DEVICE_STATE_ONLINE =
      DeviceState._(1, _omitEnumNames ? '' : 'DEVICE_STATE_ONLINE');

  /// No frame has arrived within the heartbeat timeout.
  static const DeviceState DEVICE_STATE_DISCONNECTED =
      DeviceState._(2, _omitEnumNames ? '' : 'DEVICE_STATE_DISCONNECTED');

  static const $core.List<DeviceState> values = <DeviceState>[
    DEVICE_STATE_UNSPECIFIED,
    DEVICE_STATE_ONLINE,
    DEVICE_STATE_DISCONNECTED,
  ];

  static final $core.List<DeviceState?> _byValue =
      $pb.ProtobufEnum.$_initByValueList(values, 2);
  static DeviceState? valueOf($core.int value) =>
      value < 0 || value >= _byValue.length ? null : _byValue[value];

  const DeviceState._(super.value, super.name);
}

const $core.bool _omitEnumNames =
    $core.bool.fromEnvironment('protobuf.omit_enum_names');

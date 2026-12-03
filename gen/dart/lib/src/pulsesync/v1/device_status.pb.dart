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
import 'package:protobuf/well_known_types/google/protobuf/timestamp.pb.dart'
    as $0;

import 'device_status.pbenum.dart';

export 'package:protobuf/protobuf.dart' show GeneratedMessageGenericExtensions;

export 'device_status.pbenum.dart';

/// DeviceStatus is published by the heartbeat detector (the stream workers) to
/// the device-status topic when a device's state changes, and forwarded to the
/// API's live feed. Different workers may publish one device's changes, so
/// they can arrive out of order: keep the one with the latest last_seen_at,
/// and on a tie the DISCONNECTED one (a device that goes silent again is
/// flagged with the same last_seen_at as its reconnect). A change can also be
/// published more than once.
class DeviceStatus extends $pb.GeneratedMessage {
  factory DeviceStatus({
    $core.String? deviceId,
    $0.Timestamp? lastSeenAt,
    DeviceState? state,
    $0.Timestamp? detectedAt,
  }) {
    final result = DeviceStatus._();
    if (deviceId != null) result.deviceId = deviceId;
    if (lastSeenAt != null) result.lastSeenAt = lastSeenAt;
    if (state != null) result.state = state;
    if (detectedAt != null) result.detectedAt = detectedAt;
    return result;
  }

  DeviceStatus._();

  factory DeviceStatus.fromBuffer($core.List<$core.int> data,
          [$pb.ExtensionRegistry registry = $pb.ExtensionRegistry.EMPTY]) =>
      DeviceStatus()..mergeFromBuffer(data, registry);
  factory DeviceStatus.fromJson($core.String json,
          [$pb.ExtensionRegistry registry = $pb.ExtensionRegistry.EMPTY]) =>
      DeviceStatus()..mergeFromJson(json, registry);

  static final $pb.BuilderInfo _i = $pb.BuilderInfo(
      _omitMessageNames ? '' : 'DeviceStatus',
      package: const $pb.PackageName(_omitMessageNames ? '' : 'pulsesync.v1'),
      createEmptyInstance: DeviceStatus.$_createMessage)
    ..aOS(1, _omitFieldNames ? '' : 'deviceId')
    ..aOM<$0.Timestamp>(2, _omitFieldNames ? '' : 'lastSeenAt',
        subBuilder: $0.Timestamp.$_createMessage)
    ..aE<DeviceState>(3, _omitFieldNames ? '' : 'state',
        enumValues: DeviceState.values)
    ..aOM<$0.Timestamp>(4, _omitFieldNames ? '' : 'detectedAt',
        subBuilder: $0.Timestamp.$_createMessage)
    ..hasRequiredFields = false;

  @$core.Deprecated('See https://github.com/google/protobuf.dart/issues/998.')
  DeviceStatus clone() => deepCopy();
  @$core.Deprecated('See https://github.com/google/protobuf.dart/issues/998.')
  DeviceStatus copyWith(void Function(DeviceStatus) updates) =>
      super.copyWith((message) => updates(message as DeviceStatus))
          as DeviceStatus;

  @$core.override
  $pb.BuilderInfo get info_ => _i;

  @$core.pragma('dart2js:noInline')
  @$core.Deprecated('Use DeviceStatus() / DeviceStatus.new instead')
  static DeviceStatus create() => DeviceStatus._();
  static $pb.GeneratedMessage $_createMessage() => DeviceStatus._();
  @$core.override
  DeviceStatus createEmptyInstance() => DeviceStatus._();
  @$core.pragma('dart2js:noInline')
  static DeviceStatus getDefault() =>
      _defaultInstance ??= $pb.GeneratedMessage.$_defaultFor<DeviceStatus>(
          DeviceStatus.$_createMessage);
  static DeviceStatus? _defaultInstance;

  @$pb.TagNumber(1)
  $core.String get deviceId => $_getSZ(0);
  @$pb.TagNumber(1)
  set deviceId($core.String value) => $_setString(0, value);
  @$pb.TagNumber(1)
  $core.bool hasDeviceId() => $_has(0);
  @$pb.TagNumber(1)
  void clearDeviceId() => $_clearField(1);

  /// When the last frame from the device was ingested (ingest's clock, never
  /// later than the worker's).
  @$pb.TagNumber(2)
  $0.Timestamp get lastSeenAt => $_getN(1);
  @$pb.TagNumber(2)
  set lastSeenAt($0.Timestamp value) => $_setField(2, value);
  @$pb.TagNumber(2)
  $core.bool hasLastSeenAt() => $_has(1);
  @$pb.TagNumber(2)
  void clearLastSeenAt() => $_clearField(2);
  @$pb.TagNumber(2)
  $0.Timestamp ensureLastSeenAt() => $_ensure(1);

  @$pb.TagNumber(3)
  DeviceState get state => $_getN(2);
  @$pb.TagNumber(3)
  set state(DeviceState value) => $_setField(3, value);
  @$pb.TagNumber(3)
  $core.bool hasState() => $_has(2);
  @$pb.TagNumber(3)
  void clearState() => $_clearField(3);

  /// When a stream worker detected the change (the worker's clock): for
  /// DISCONNECTED, when it found the device silent longer than the heartbeat
  /// timeout (WORKERS_HEARTBEAT_TIMEOUT); for ONLINE, when it consumed the
  /// first frame after that.
  @$pb.TagNumber(4)
  $0.Timestamp get detectedAt => $_getN(3);
  @$pb.TagNumber(4)
  set detectedAt($0.Timestamp value) => $_setField(4, value);
  @$pb.TagNumber(4)
  $core.bool hasDetectedAt() => $_has(3);
  @$pb.TagNumber(4)
  void clearDetectedAt() => $_clearField(4);
  @$pb.TagNumber(4)
  $0.Timestamp ensureDetectedAt() => $_ensure(3);
}

const $core.bool _omitFieldNames =
    $core.bool.fromEnvironment('protobuf.omit_field_names');
const $core.bool _omitMessageNames =
    $core.bool.fromEnvironment('protobuf.omit_message_names');

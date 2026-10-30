// This is a generated file - do not edit.
//
// Generated from pulsesync/v1/telemetry.proto.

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

export 'package:protobuf/protobuf.dart' show GeneratedMessageGenericExtensions;

/// TelemetryFrame is one reading from a patient-worn device, produced by the
/// simulator and accepted by the ingest service.
class TelemetryFrame extends $pb.GeneratedMessage {
  factory TelemetryFrame({
    $core.String? deviceId,
    $core.String? patientId,
    $core.int? seq,
    $core.double? heartRateBpm,
    $core.double? spo2Percent,
    $core.double? temperatureCelsius,
    $0.Timestamp? sentAt,
    $0.Timestamp? ingestedAt,
  }) {
    final result = TelemetryFrame._();
    if (deviceId != null) result.deviceId = deviceId;
    if (patientId != null) result.patientId = patientId;
    if (seq != null) result.seq = seq;
    if (heartRateBpm != null) result.heartRateBpm = heartRateBpm;
    if (spo2Percent != null) result.spo2Percent = spo2Percent;
    if (temperatureCelsius != null)
      result.temperatureCelsius = temperatureCelsius;
    if (sentAt != null) result.sentAt = sentAt;
    if (ingestedAt != null) result.ingestedAt = ingestedAt;
    return result;
  }

  TelemetryFrame._();

  factory TelemetryFrame.fromBuffer($core.List<$core.int> data,
          [$pb.ExtensionRegistry registry = $pb.ExtensionRegistry.EMPTY]) =>
      TelemetryFrame()..mergeFromBuffer(data, registry);
  factory TelemetryFrame.fromJson($core.String json,
          [$pb.ExtensionRegistry registry = $pb.ExtensionRegistry.EMPTY]) =>
      TelemetryFrame()..mergeFromJson(json, registry);

  static final $pb.BuilderInfo _i = $pb.BuilderInfo(
      _omitMessageNames ? '' : 'TelemetryFrame',
      package: const $pb.PackageName(_omitMessageNames ? '' : 'pulsesync.v1'),
      createEmptyInstance: TelemetryFrame.$_createMessage)
    ..aOS(1, _omitFieldNames ? '' : 'deviceId')
    ..aOS(2, _omitFieldNames ? '' : 'patientId')
    ..aI(3, _omitFieldNames ? '' : 'seq', fieldType: $pb.PbFieldType.OU3)
    ..aD(4, _omitFieldNames ? '' : 'heartRateBpm')
    ..aD(5, _omitFieldNames ? '' : 'spo2Percent')
    ..aD(6, _omitFieldNames ? '' : 'temperatureCelsius')
    ..aOM<$0.Timestamp>(7, _omitFieldNames ? '' : 'sentAt',
        subBuilder: $0.Timestamp.$_createMessage)
    ..aOM<$0.Timestamp>(8, _omitFieldNames ? '' : 'ingestedAt',
        subBuilder: $0.Timestamp.$_createMessage)
    ..hasRequiredFields = false;

  @$core.Deprecated('See https://github.com/google/protobuf.dart/issues/998.')
  TelemetryFrame clone() => deepCopy();
  @$core.Deprecated('See https://github.com/google/protobuf.dart/issues/998.')
  TelemetryFrame copyWith(void Function(TelemetryFrame) updates) =>
      super.copyWith((message) => updates(message as TelemetryFrame))
          as TelemetryFrame;

  @$core.override
  $pb.BuilderInfo get info_ => _i;

  @$core.pragma('dart2js:noInline')
  @$core.Deprecated('Use TelemetryFrame() / TelemetryFrame.new instead')
  static TelemetryFrame create() => TelemetryFrame._();
  static $pb.GeneratedMessage $_createMessage() => TelemetryFrame._();
  @$core.override
  TelemetryFrame createEmptyInstance() => TelemetryFrame._();
  @$core.pragma('dart2js:noInline')
  static TelemetryFrame getDefault() =>
      _defaultInstance ??= $pb.GeneratedMessage.$_defaultFor<TelemetryFrame>(
          TelemetryFrame.$_createMessage);
  static TelemetryFrame? _defaultInstance;

  @$pb.TagNumber(1)
  $core.String get deviceId => $_getSZ(0);
  @$pb.TagNumber(1)
  set deviceId($core.String value) => $_setString(0, value);
  @$pb.TagNumber(1)
  $core.bool hasDeviceId() => $_has(0);
  @$pb.TagNumber(1)
  void clearDeviceId() => $_clearField(1);

  @$pb.TagNumber(2)
  $core.String get patientId => $_getSZ(1);
  @$pb.TagNumber(2)
  set patientId($core.String value) => $_setString(1, value);
  @$pb.TagNumber(2)
  $core.bool hasPatientId() => $_has(1);
  @$pb.TagNumber(2)
  void clearPatientId() => $_clearField(2);

  /// Per-device sequence number, increasing by one for each frame sent. Used to
  /// detect gaps and duplicates. uint32 allows ~4.3 billion frames per device
  /// (~136 years at 1 Hz, ~13.6 years at 10 Hz) and stays a plain number in
  /// TypeScript, Dart and JSON.
  @$pb.TagNumber(3)
  $core.int get seq => $_getIZ(2);
  @$pb.TagNumber(3)
  set seq($core.int value) => $_setUnsignedInt32(2, value);
  @$pb.TagNumber(3)
  $core.bool hasSeq() => $_has(2);
  @$pb.TagNumber(3)
  void clearSeq() => $_clearField(3);

  /// Heart rate in beats per minute.
  @$pb.TagNumber(4)
  $core.double get heartRateBpm => $_getN(3);
  @$pb.TagNumber(4)
  set heartRateBpm($core.double value) => $_setDouble(3, value);
  @$pb.TagNumber(4)
  $core.bool hasHeartRateBpm() => $_has(3);
  @$pb.TagNumber(4)
  void clearHeartRateBpm() => $_clearField(4);

  /// Blood oxygen saturation as a percentage, 0-100.
  @$pb.TagNumber(5)
  $core.double get spo2Percent => $_getN(4);
  @$pb.TagNumber(5)
  set spo2Percent($core.double value) => $_setDouble(4, value);
  @$pb.TagNumber(5)
  $core.bool hasSpo2Percent() => $_has(4);
  @$pb.TagNumber(5)
  void clearSpo2Percent() => $_clearField(5);

  /// Body temperature in degrees Celsius.
  @$pb.TagNumber(6)
  $core.double get temperatureCelsius => $_getN(5);
  @$pb.TagNumber(6)
  set temperatureCelsius($core.double value) => $_setDouble(5, value);
  @$pb.TagNumber(6)
  $core.bool hasTemperatureCelsius() => $_has(5);
  @$pb.TagNumber(6)
  void clearTemperatureCelsius() => $_clearField(6);

  /// When the device sent the frame, by the simulator's clock.
  @$pb.TagNumber(7)
  $0.Timestamp get sentAt => $_getN(6);
  @$pb.TagNumber(7)
  set sentAt($0.Timestamp value) => $_setField(7, value);
  @$pb.TagNumber(7)
  $core.bool hasSentAt() => $_has(6);
  @$pb.TagNumber(7)
  void clearSentAt() => $_clearField(7);
  @$pb.TagNumber(7)
  $0.Timestamp ensureSentAt() => $_ensure(6);

  /// When the ingest service accepted the frame. Set by ingest, not the device.
  @$pb.TagNumber(8)
  $0.Timestamp get ingestedAt => $_getN(7);
  @$pb.TagNumber(8)
  set ingestedAt($0.Timestamp value) => $_setField(8, value);
  @$pb.TagNumber(8)
  $core.bool hasIngestedAt() => $_has(7);
  @$pb.TagNumber(8)
  void clearIngestedAt() => $_clearField(8);
  @$pb.TagNumber(8)
  $0.Timestamp ensureIngestedAt() => $_ensure(7);
}

const $core.bool _omitFieldNames =
    $core.bool.fromEnvironment('protobuf.omit_field_names');
const $core.bool _omitMessageNames =
    $core.bool.fromEnvironment('protobuf.omit_message_names');

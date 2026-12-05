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
import 'package:protobuf/well_known_types/google/protobuf/duration.pb.dart'
    as $0;
import 'package:protobuf/well_known_types/google/protobuf/timestamp.pb.dart'
    as $1;

import 'alert.pbenum.dart';

export 'package:protobuf/protobuf.dart' show GeneratedMessageGenericExtensions;

export 'alert.pbenum.dart';

/// Alert is raised by the rules engine when a patient's vitals cross a
/// threshold, and delivered to caregivers by the alert service.
class Alert extends $pb.GeneratedMessage {
  factory Alert({
    $core.String? alertId,
    $core.String? patientId,
    Metric? metric,
    $core.double? value,
    $core.double? threshold,
    Severity? severity,
    $0.Duration? window,
    HopTimestamps? hops,
    $core.List<$core.int>? mac,
  }) {
    final result = Alert._();
    if (alertId != null) result.alertId = alertId;
    if (patientId != null) result.patientId = patientId;
    if (metric != null) result.metric = metric;
    if (value != null) result.value = value;
    if (threshold != null) result.threshold = threshold;
    if (severity != null) result.severity = severity;
    if (window != null) result.window = window;
    if (hops != null) result.hops = hops;
    if (mac != null) result.mac = mac;
    return result;
  }

  Alert._();

  factory Alert.fromBuffer($core.List<$core.int> data,
          [$pb.ExtensionRegistry registry = $pb.ExtensionRegistry.EMPTY]) =>
      Alert()..mergeFromBuffer(data, registry);
  factory Alert.fromJson($core.String json,
          [$pb.ExtensionRegistry registry = $pb.ExtensionRegistry.EMPTY]) =>
      Alert()..mergeFromJson(json, registry);

  static final $pb.BuilderInfo _i = $pb.BuilderInfo(
      _omitMessageNames ? '' : 'Alert',
      package: const $pb.PackageName(_omitMessageNames ? '' : 'pulsesync.v1'),
      createEmptyInstance: Alert.$_createMessage)
    ..aOS(1, _omitFieldNames ? '' : 'alertId')
    ..aOS(2, _omitFieldNames ? '' : 'patientId')
    ..aE<Metric>(3, _omitFieldNames ? '' : 'metric', enumValues: Metric.values)
    ..aD(4, _omitFieldNames ? '' : 'value')
    ..aD(5, _omitFieldNames ? '' : 'threshold')
    ..aE<Severity>(6, _omitFieldNames ? '' : 'severity',
        enumValues: Severity.values)
    ..aOM<$0.Duration>(7, _omitFieldNames ? '' : 'window',
        subBuilder: $0.Duration.$_createMessage)
    ..aOM<HopTimestamps>(8, _omitFieldNames ? '' : 'hops',
        subBuilder: HopTimestamps.$_createMessage)
    ..a<$core.List<$core.int>>(
        9, _omitFieldNames ? '' : 'mac', $pb.PbFieldType.OY)
    ..hasRequiredFields = false;

  @$core.Deprecated('See https://github.com/google/protobuf.dart/issues/998.')
  Alert clone() => deepCopy();
  @$core.Deprecated('See https://github.com/google/protobuf.dart/issues/998.')
  Alert copyWith(void Function(Alert) updates) =>
      super.copyWith((message) => updates(message as Alert)) as Alert;

  @$core.override
  $pb.BuilderInfo get info_ => _i;

  @$core.pragma('dart2js:noInline')
  @$core.Deprecated('Use Alert() / Alert.new instead')
  static Alert create() => Alert._();
  static $pb.GeneratedMessage $_createMessage() => Alert._();
  @$core.override
  Alert createEmptyInstance() => Alert._();
  @$core.pragma('dart2js:noInline')
  static Alert getDefault() => _defaultInstance ??=
      $pb.GeneratedMessage.$_defaultFor<Alert>(Alert.$_createMessage);
  static Alert? _defaultInstance;

  @$pb.TagNumber(1)
  $core.String get alertId => $_getSZ(0);
  @$pb.TagNumber(1)
  set alertId($core.String value) => $_setString(0, value);
  @$pb.TagNumber(1)
  $core.bool hasAlertId() => $_has(0);
  @$pb.TagNumber(1)
  void clearAlertId() => $_clearField(1);

  @$pb.TagNumber(2)
  $core.String get patientId => $_getSZ(1);
  @$pb.TagNumber(2)
  set patientId($core.String value) => $_setString(1, value);
  @$pb.TagNumber(2)
  $core.bool hasPatientId() => $_has(1);
  @$pb.TagNumber(2)
  void clearPatientId() => $_clearField(2);

  @$pb.TagNumber(3)
  Metric get metric => $_getN(2);
  @$pb.TagNumber(3)
  set metric(Metric value) => $_setField(3, value);
  @$pb.TagNumber(3)
  $core.bool hasMetric() => $_has(2);
  @$pb.TagNumber(3)
  void clearMetric() => $_clearField(3);

  /// The observed value that triggered the alert, in the metric's unit (see the
  /// TelemetryFrame field names). For windowed rules this is the aggregate over
  /// the window.
  @$pb.TagNumber(4)
  $core.double get value => $_getN(3);
  @$pb.TagNumber(4)
  set value($core.double value) => $_setDouble(3, value);
  @$pb.TagNumber(4)
  $core.bool hasValue() => $_has(3);
  @$pb.TagNumber(4)
  void clearValue() => $_clearField(4);

  /// The threshold that was crossed, in the same unit as value.
  @$pb.TagNumber(5)
  $core.double get threshold => $_getN(4);
  @$pb.TagNumber(5)
  set threshold($core.double value) => $_setDouble(4, value);
  @$pb.TagNumber(5)
  $core.bool hasThreshold() => $_has(4);
  @$pb.TagNumber(5)
  void clearThreshold() => $_clearField(5);

  @$pb.TagNumber(6)
  Severity get severity => $_getN(5);
  @$pb.TagNumber(6)
  set severity(Severity value) => $_setField(6, value);
  @$pb.TagNumber(6)
  $core.bool hasSeverity() => $_has(5);
  @$pb.TagNumber(6)
  void clearSeverity() => $_clearField(6);

  /// Length of the evaluation window for windowed rules (e.g. average heart
  /// rate over 30 s). Unset for instant threshold rules.
  @$pb.TagNumber(7)
  $0.Duration get window => $_getN(6);
  @$pb.TagNumber(7)
  set window($0.Duration value) => $_setField(7, value);
  @$pb.TagNumber(7)
  $core.bool hasWindow() => $_has(6);
  @$pb.TagNumber(7)
  void clearWindow() => $_clearField(7);
  @$pb.TagNumber(7)
  $0.Duration ensureWindow() => $_ensure(6);

  /// Timeline of the frame that triggered the alert, for per-hop latency.
  @$pb.TagNumber(8)
  HopTimestamps get hops => $_getN(7);
  @$pb.TagNumber(8)
  set hops(HopTimestamps value) => $_setField(8, value);
  @$pb.TagNumber(8)
  $core.bool hasHops() => $_has(7);
  @$pb.TagNumber(8)
  void clearHops() => $_clearField(8);
  @$pb.TagNumber(8)
  HopTimestamps ensureHops() => $_ensure(7);

  /// The workers' HMAC-SHA256 of the fields above that the persist service
  /// stores (all but hops' ingested_at, consumed_at, dispatched_at and
  /// received_at), under a key derived from LOG_HASH_KEY, so persist, the
  /// API's live feed and the alert service take only alerts the workers
  /// raised (internal/alertsig). Unset if the workers have no LOG_HASH_KEY,
  /// and on alerts the live feed sends to clients.
  @$pb.TagNumber(9)
  $core.List<$core.int> get mac => $_getN(8);
  @$pb.TagNumber(9)
  set mac($core.List<$core.int> value) => $_setBytes(8, value);
  @$pb.TagNumber(9)
  $core.bool hasMac() => $_has(8);
  @$pb.TagNumber(9)
  void clearMac() => $_clearField(9);
}

/// AlertCleared says a patient's alert condition has closed: no reading has
/// breached its rule for the workers' clear-after time (WORKERS_ALERT_CLEAR_AFTER).
/// The stream workers publish it to the alert-clears topic, and the API
/// forwards it to the live feed. The condition is the one alert_id belongs
/// to: the patient, metric, severity and window repeat that alert's.
class AlertCleared extends $pb.GeneratedMessage {
  factory AlertCleared({
    $core.String? alertId,
    $core.String? patientId,
    Metric? metric,
    Severity? severity,
    $0.Duration? window,
    $1.Timestamp? clearedAt,
  }) {
    final result = AlertCleared._();
    if (alertId != null) result.alertId = alertId;
    if (patientId != null) result.patientId = patientId;
    if (metric != null) result.metric = metric;
    if (severity != null) result.severity = severity;
    if (window != null) result.window = window;
    if (clearedAt != null) result.clearedAt = clearedAt;
    return result;
  }

  AlertCleared._();

  factory AlertCleared.fromBuffer($core.List<$core.int> data,
          [$pb.ExtensionRegistry registry = $pb.ExtensionRegistry.EMPTY]) =>
      AlertCleared()..mergeFromBuffer(data, registry);
  factory AlertCleared.fromJson($core.String json,
          [$pb.ExtensionRegistry registry = $pb.ExtensionRegistry.EMPTY]) =>
      AlertCleared()..mergeFromJson(json, registry);

  static final $pb.BuilderInfo _i = $pb.BuilderInfo(
      _omitMessageNames ? '' : 'AlertCleared',
      package: const $pb.PackageName(_omitMessageNames ? '' : 'pulsesync.v1'),
      createEmptyInstance: AlertCleared.$_createMessage)
    ..aOS(1, _omitFieldNames ? '' : 'alertId')
    ..aOS(2, _omitFieldNames ? '' : 'patientId')
    ..aE<Metric>(3, _omitFieldNames ? '' : 'metric', enumValues: Metric.values)
    ..aE<Severity>(4, _omitFieldNames ? '' : 'severity',
        enumValues: Severity.values)
    ..aOM<$0.Duration>(5, _omitFieldNames ? '' : 'window',
        subBuilder: $0.Duration.$_createMessage)
    ..aOM<$1.Timestamp>(6, _omitFieldNames ? '' : 'clearedAt',
        subBuilder: $1.Timestamp.$_createMessage)
    ..hasRequiredFields = false;

  @$core.Deprecated('See https://github.com/google/protobuf.dart/issues/998.')
  AlertCleared clone() => deepCopy();
  @$core.Deprecated('See https://github.com/google/protobuf.dart/issues/998.')
  AlertCleared copyWith(void Function(AlertCleared) updates) =>
      super.copyWith((message) => updates(message as AlertCleared))
          as AlertCleared;

  @$core.override
  $pb.BuilderInfo get info_ => _i;

  @$core.pragma('dart2js:noInline')
  @$core.Deprecated('Use AlertCleared() / AlertCleared.new instead')
  static AlertCleared create() => AlertCleared._();
  static $pb.GeneratedMessage $_createMessage() => AlertCleared._();
  @$core.override
  AlertCleared createEmptyInstance() => AlertCleared._();
  @$core.pragma('dart2js:noInline')
  static AlertCleared getDefault() =>
      _defaultInstance ??= $pb.GeneratedMessage.$_defaultFor<AlertCleared>(
          AlertCleared.$_createMessage);
  static AlertCleared? _defaultInstance;

  /// The condition's latest alert (a still-open condition alerts again every
  /// WORKERS_ALERT_RENOTIFY, under a new alert_id).
  @$pb.TagNumber(1)
  $core.String get alertId => $_getSZ(0);
  @$pb.TagNumber(1)
  set alertId($core.String value) => $_setString(0, value);
  @$pb.TagNumber(1)
  $core.bool hasAlertId() => $_has(0);
  @$pb.TagNumber(1)
  void clearAlertId() => $_clearField(1);

  @$pb.TagNumber(2)
  $core.String get patientId => $_getSZ(1);
  @$pb.TagNumber(2)
  set patientId($core.String value) => $_setString(1, value);
  @$pb.TagNumber(2)
  $core.bool hasPatientId() => $_has(1);
  @$pb.TagNumber(2)
  void clearPatientId() => $_clearField(2);

  @$pb.TagNumber(3)
  Metric get metric => $_getN(2);
  @$pb.TagNumber(3)
  set metric(Metric value) => $_setField(3, value);
  @$pb.TagNumber(3)
  $core.bool hasMetric() => $_has(2);
  @$pb.TagNumber(3)
  void clearMetric() => $_clearField(3);

  @$pb.TagNumber(4)
  Severity get severity => $_getN(3);
  @$pb.TagNumber(4)
  set severity(Severity value) => $_setField(4, value);
  @$pb.TagNumber(4)
  $core.bool hasSeverity() => $_has(3);
  @$pb.TagNumber(4)
  void clearSeverity() => $_clearField(4);

  /// Unset for instant rules, as in Alert.
  @$pb.TagNumber(5)
  $0.Duration get window => $_getN(4);
  @$pb.TagNumber(5)
  set window($0.Duration value) => $_setField(5, value);
  @$pb.TagNumber(5)
  $core.bool hasWindow() => $_has(4);
  @$pb.TagNumber(5)
  void clearWindow() => $_clearField(5);
  @$pb.TagNumber(5)
  $0.Duration ensureWindow() => $_ensure(4);

  /// When the workers closed the condition.
  @$pb.TagNumber(6)
  $1.Timestamp get clearedAt => $_getN(5);
  @$pb.TagNumber(6)
  set clearedAt($1.Timestamp value) => $_setField(6, value);
  @$pb.TagNumber(6)
  $core.bool hasClearedAt() => $_has(5);
  @$pb.TagNumber(6)
  void clearClearedAt() => $_clearField(6);
  @$pb.TagNumber(6)
  $1.Timestamp ensureClearedAt() => $_ensure(5);
}

/// HopTimestamps records when a triggering frame and its alert passed each hop
/// between the simulator and the caregiver's phone. Each hop sets its own field.
class HopTimestamps extends $pb.GeneratedMessage {
  factory HopTimestamps({
    $1.Timestamp? sentAt,
    $1.Timestamp? ingestedAt,
    $1.Timestamp? consumedAt,
    $1.Timestamp? detectedAt,
    $1.Timestamp? dispatchedAt,
    $1.Timestamp? receivedAt,
  }) {
    final result = HopTimestamps._();
    if (sentAt != null) result.sentAt = sentAt;
    if (ingestedAt != null) result.ingestedAt = ingestedAt;
    if (consumedAt != null) result.consumedAt = consumedAt;
    if (detectedAt != null) result.detectedAt = detectedAt;
    if (dispatchedAt != null) result.dispatchedAt = dispatchedAt;
    if (receivedAt != null) result.receivedAt = receivedAt;
    return result;
  }

  HopTimestamps._();

  factory HopTimestamps.fromBuffer($core.List<$core.int> data,
          [$pb.ExtensionRegistry registry = $pb.ExtensionRegistry.EMPTY]) =>
      HopTimestamps()..mergeFromBuffer(data, registry);
  factory HopTimestamps.fromJson($core.String json,
          [$pb.ExtensionRegistry registry = $pb.ExtensionRegistry.EMPTY]) =>
      HopTimestamps()..mergeFromJson(json, registry);

  static final $pb.BuilderInfo _i = $pb.BuilderInfo(
      _omitMessageNames ? '' : 'HopTimestamps',
      package: const $pb.PackageName(_omitMessageNames ? '' : 'pulsesync.v1'),
      createEmptyInstance: HopTimestamps.$_createMessage)
    ..aOM<$1.Timestamp>(1, _omitFieldNames ? '' : 'sentAt',
        subBuilder: $1.Timestamp.$_createMessage)
    ..aOM<$1.Timestamp>(2, _omitFieldNames ? '' : 'ingestedAt',
        subBuilder: $1.Timestamp.$_createMessage)
    ..aOM<$1.Timestamp>(3, _omitFieldNames ? '' : 'consumedAt',
        subBuilder: $1.Timestamp.$_createMessage)
    ..aOM<$1.Timestamp>(4, _omitFieldNames ? '' : 'detectedAt',
        subBuilder: $1.Timestamp.$_createMessage)
    ..aOM<$1.Timestamp>(5, _omitFieldNames ? '' : 'dispatchedAt',
        subBuilder: $1.Timestamp.$_createMessage)
    ..aOM<$1.Timestamp>(6, _omitFieldNames ? '' : 'receivedAt',
        subBuilder: $1.Timestamp.$_createMessage)
    ..hasRequiredFields = false;

  @$core.Deprecated('See https://github.com/google/protobuf.dart/issues/998.')
  HopTimestamps clone() => deepCopy();
  @$core.Deprecated('See https://github.com/google/protobuf.dart/issues/998.')
  HopTimestamps copyWith(void Function(HopTimestamps) updates) =>
      super.copyWith((message) => updates(message as HopTimestamps))
          as HopTimestamps;

  @$core.override
  $pb.BuilderInfo get info_ => _i;

  @$core.pragma('dart2js:noInline')
  @$core.Deprecated('Use HopTimestamps() / HopTimestamps.new instead')
  static HopTimestamps create() => HopTimestamps._();
  static $pb.GeneratedMessage $_createMessage() => HopTimestamps._();
  @$core.override
  HopTimestamps createEmptyInstance() => HopTimestamps._();
  @$core.pragma('dart2js:noInline')
  static HopTimestamps getDefault() =>
      _defaultInstance ??= $pb.GeneratedMessage.$_defaultFor<HopTimestamps>(
          HopTimestamps.$_createMessage);
  static HopTimestamps? _defaultInstance;

  /// The device sent the frame (simulator clock).
  @$pb.TagNumber(1)
  $1.Timestamp get sentAt => $_getN(0);
  @$pb.TagNumber(1)
  set sentAt($1.Timestamp value) => $_setField(1, value);
  @$pb.TagNumber(1)
  $core.bool hasSentAt() => $_has(0);
  @$pb.TagNumber(1)
  void clearSentAt() => $_clearField(1);
  @$pb.TagNumber(1)
  $1.Timestamp ensureSentAt() => $_ensure(0);

  /// The ingest service accepted the frame.
  @$pb.TagNumber(2)
  $1.Timestamp get ingestedAt => $_getN(1);
  @$pb.TagNumber(2)
  set ingestedAt($1.Timestamp value) => $_setField(2, value);
  @$pb.TagNumber(2)
  $core.bool hasIngestedAt() => $_has(1);
  @$pb.TagNumber(2)
  void clearIngestedAt() => $_clearField(2);
  @$pb.TagNumber(2)
  $1.Timestamp ensureIngestedAt() => $_ensure(1);

  /// A stream worker consumed the frame from Kafka.
  @$pb.TagNumber(3)
  $1.Timestamp get consumedAt => $_getN(2);
  @$pb.TagNumber(3)
  set consumedAt($1.Timestamp value) => $_setField(3, value);
  @$pb.TagNumber(3)
  $core.bool hasConsumedAt() => $_has(2);
  @$pb.TagNumber(3)
  void clearConsumedAt() => $_clearField(3);
  @$pb.TagNumber(3)
  $1.Timestamp ensureConsumedAt() => $_ensure(2);

  /// The rules engine detected the condition and created the alert.
  @$pb.TagNumber(4)
  $1.Timestamp get detectedAt => $_getN(3);
  @$pb.TagNumber(4)
  set detectedAt($1.Timestamp value) => $_setField(4, value);
  @$pb.TagNumber(4)
  $core.bool hasDetectedAt() => $_has(3);
  @$pb.TagNumber(4)
  void clearDetectedAt() => $_clearField(4);
  @$pb.TagNumber(4)
  $1.Timestamp ensureDetectedAt() => $_ensure(3);

  /// The alert service handed the alert to FCM.
  @$pb.TagNumber(5)
  $1.Timestamp get dispatchedAt => $_getN(4);
  @$pb.TagNumber(5)
  set dispatchedAt($1.Timestamp value) => $_setField(5, value);
  @$pb.TagNumber(5)
  $core.bool hasDispatchedAt() => $_has(4);
  @$pb.TagNumber(5)
  void clearDispatchedAt() => $_clearField(5);
  @$pb.TagNumber(5)
  $1.Timestamp ensureDispatchedAt() => $_ensure(4);

  /// The caregiver's phone received the push notification (device clock).
  @$pb.TagNumber(6)
  $1.Timestamp get receivedAt => $_getN(5);
  @$pb.TagNumber(6)
  set receivedAt($1.Timestamp value) => $_setField(6, value);
  @$pb.TagNumber(6)
  $core.bool hasReceivedAt() => $_has(5);
  @$pb.TagNumber(6)
  void clearReceivedAt() => $_clearField(6);
  @$pb.TagNumber(6)
  $1.Timestamp ensureReceivedAt() => $_ensure(5);
}

const $core.bool _omitFieldNames =
    $core.bool.fromEnvironment('protobuf.omit_field_names');
const $core.bool _omitMessageNames =
    $core.bool.fromEnvironment('protobuf.omit_message_names');

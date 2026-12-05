// This is a generated file - do not edit.
//
// Generated from pulsesync/v1/live.proto.

// @dart = 3.3

// ignore_for_file: annotate_overrides, camel_case_types, comment_references
// ignore_for_file: constant_identifier_names
// ignore_for_file: curly_braces_in_flow_control_structures
// ignore_for_file: deprecated_member_use_from_same_package, library_prefixes
// ignore_for_file: non_constant_identifier_names, prefer_relative_imports

import 'dart:core' as $core;

import 'package:protobuf/protobuf.dart' as $pb;

import 'alert.pb.dart' as $1;
import 'device_status.pb.dart' as $2;
import 'telemetry.pb.dart' as $0;

export 'package:protobuf/protobuf.dart' show GeneratedMessageGenericExtensions;

enum LiveRequest_Request { auth, subscribe, notSet }

/// LiveRequest is a message from a client to the API's live feed
/// (GET /v1/live), sent as protojson in a WebSocket text message. The first
/// must be auth, within 5 seconds of connecting.
class LiveRequest extends $pb.GeneratedMessage {
  factory LiveRequest({
    LiveAuth? auth,
    LiveSubscribe? subscribe,
  }) {
    final result = LiveRequest._();
    if (auth != null) result.auth = auth;
    if (subscribe != null) result.subscribe = subscribe;
    return result;
  }

  LiveRequest._();

  factory LiveRequest.fromBuffer($core.List<$core.int> data,
          [$pb.ExtensionRegistry registry = $pb.ExtensionRegistry.EMPTY]) =>
      LiveRequest()..mergeFromBuffer(data, registry);
  factory LiveRequest.fromJson($core.String json,
          [$pb.ExtensionRegistry registry = $pb.ExtensionRegistry.EMPTY]) =>
      LiveRequest()..mergeFromJson(json, registry);

  static const $core.Map<$core.int, LiveRequest_Request>
      _LiveRequest_RequestByTag = {
    1: LiveRequest_Request.auth,
    2: LiveRequest_Request.subscribe,
    0: LiveRequest_Request.notSet
  };
  static final $pb.BuilderInfo _i = $pb.BuilderInfo(
      _omitMessageNames ? '' : 'LiveRequest',
      package: const $pb.PackageName(_omitMessageNames ? '' : 'pulsesync.v1'),
      createEmptyInstance: LiveRequest.$_createMessage)
    ..oo(0, [1, 2])
    ..aOM<LiveAuth>(1, _omitFieldNames ? '' : 'auth',
        subBuilder: LiveAuth.$_createMessage)
    ..aOM<LiveSubscribe>(2, _omitFieldNames ? '' : 'subscribe',
        subBuilder: LiveSubscribe.$_createMessage)
    ..hasRequiredFields = false;

  @$core.Deprecated('See https://github.com/google/protobuf.dart/issues/998.')
  LiveRequest clone() => deepCopy();
  @$core.Deprecated('See https://github.com/google/protobuf.dart/issues/998.')
  LiveRequest copyWith(void Function(LiveRequest) updates) =>
      super.copyWith((message) => updates(message as LiveRequest))
          as LiveRequest;

  @$core.override
  $pb.BuilderInfo get info_ => _i;

  @$core.pragma('dart2js:noInline')
  @$core.Deprecated('Use LiveRequest() / LiveRequest.new instead')
  static LiveRequest create() => LiveRequest._();
  static $pb.GeneratedMessage $_createMessage() => LiveRequest._();
  @$core.override
  LiveRequest createEmptyInstance() => LiveRequest._();
  @$core.pragma('dart2js:noInline')
  static LiveRequest getDefault() =>
      _defaultInstance ??= $pb.GeneratedMessage.$_defaultFor<LiveRequest>(
          LiveRequest.$_createMessage);
  static LiveRequest? _defaultInstance;

  @$pb.TagNumber(1)
  @$pb.TagNumber(2)
  LiveRequest_Request whichRequest() =>
      _LiveRequest_RequestByTag[$_whichOneof(0)]!;
  @$pb.TagNumber(1)
  @$pb.TagNumber(2)
  void clearRequest() => $_clearField($_whichOneof(0));

  @$pb.TagNumber(1)
  LiveAuth get auth => $_getN(0);
  @$pb.TagNumber(1)
  set auth(LiveAuth value) => $_setField(1, value);
  @$pb.TagNumber(1)
  $core.bool hasAuth() => $_has(0);
  @$pb.TagNumber(1)
  void clearAuth() => $_clearField(1);
  @$pb.TagNumber(1)
  LiveAuth ensureAuth() => $_ensure(0);

  @$pb.TagNumber(2)
  LiveSubscribe get subscribe => $_getN(1);
  @$pb.TagNumber(2)
  set subscribe(LiveSubscribe value) => $_setField(2, value);
  @$pb.TagNumber(2)
  $core.bool hasSubscribe() => $_has(1);
  @$pb.TagNumber(2)
  void clearSubscribe() => $_clearField(2);
  @$pb.TagNumber(2)
  LiveSubscribe ensureSubscribe() => $_ensure(1);
}

/// LiveAuth authenticates the connection with a Firebase ID token. Send a fresh
/// one before the current token expires, or the server closes the connection.
class LiveAuth extends $pb.GeneratedMessage {
  factory LiveAuth({
    $core.String? token,
  }) {
    final result = LiveAuth._();
    if (token != null) result.token = token;
    return result;
  }

  LiveAuth._();

  factory LiveAuth.fromBuffer($core.List<$core.int> data,
          [$pb.ExtensionRegistry registry = $pb.ExtensionRegistry.EMPTY]) =>
      LiveAuth()..mergeFromBuffer(data, registry);
  factory LiveAuth.fromJson($core.String json,
          [$pb.ExtensionRegistry registry = $pb.ExtensionRegistry.EMPTY]) =>
      LiveAuth()..mergeFromJson(json, registry);

  static final $pb.BuilderInfo _i = $pb.BuilderInfo(
      _omitMessageNames ? '' : 'LiveAuth',
      package: const $pb.PackageName(_omitMessageNames ? '' : 'pulsesync.v1'),
      createEmptyInstance: LiveAuth.$_createMessage)
    ..aOS(1, _omitFieldNames ? '' : 'token')
    ..hasRequiredFields = false;

  @$core.Deprecated('See https://github.com/google/protobuf.dart/issues/998.')
  LiveAuth clone() => deepCopy();
  @$core.Deprecated('See https://github.com/google/protobuf.dart/issues/998.')
  LiveAuth copyWith(void Function(LiveAuth) updates) =>
      super.copyWith((message) => updates(message as LiveAuth)) as LiveAuth;

  @$core.override
  $pb.BuilderInfo get info_ => _i;

  @$core.pragma('dart2js:noInline')
  @$core.Deprecated('Use LiveAuth() / LiveAuth.new instead')
  static LiveAuth create() => LiveAuth._();
  static $pb.GeneratedMessage $_createMessage() => LiveAuth._();
  @$core.override
  LiveAuth createEmptyInstance() => LiveAuth._();
  @$core.pragma('dart2js:noInline')
  static LiveAuth getDefault() => _defaultInstance ??=
      $pb.GeneratedMessage.$_defaultFor<LiveAuth>(LiveAuth.$_createMessage);
  static LiveAuth? _defaultInstance;

  @$pb.TagNumber(1)
  $core.String get token => $_getSZ(0);
  @$pb.TagNumber(1)
  set token($core.String value) => $_setString(0, value);
  @$pb.TagNumber(1)
  $core.bool hasToken() => $_has(0);
  @$pb.TagNumber(1)
  void clearToken() => $_clearField(1);
}

/// LiveSubscribe replaces the connection's subscriptions: live events for these
/// patients and for every patient in these wards.
class LiveSubscribe extends $pb.GeneratedMessage {
  factory LiveSubscribe({
    $core.Iterable<$core.String>? patientIds,
    $core.Iterable<$core.String>? wards,
  }) {
    final result = LiveSubscribe._();
    if (patientIds != null) result.patientIds.addAll(patientIds);
    if (wards != null) result.wards.addAll(wards);
    return result;
  }

  LiveSubscribe._();

  factory LiveSubscribe.fromBuffer($core.List<$core.int> data,
          [$pb.ExtensionRegistry registry = $pb.ExtensionRegistry.EMPTY]) =>
      LiveSubscribe()..mergeFromBuffer(data, registry);
  factory LiveSubscribe.fromJson($core.String json,
          [$pb.ExtensionRegistry registry = $pb.ExtensionRegistry.EMPTY]) =>
      LiveSubscribe()..mergeFromJson(json, registry);

  static final $pb.BuilderInfo _i = $pb.BuilderInfo(
      _omitMessageNames ? '' : 'LiveSubscribe',
      package: const $pb.PackageName(_omitMessageNames ? '' : 'pulsesync.v1'),
      createEmptyInstance: LiveSubscribe.$_createMessage)
    ..pPS(1, _omitFieldNames ? '' : 'patientIds')
    ..pPS(2, _omitFieldNames ? '' : 'wards')
    ..hasRequiredFields = false;

  @$core.Deprecated('See https://github.com/google/protobuf.dart/issues/998.')
  LiveSubscribe clone() => deepCopy();
  @$core.Deprecated('See https://github.com/google/protobuf.dart/issues/998.')
  LiveSubscribe copyWith(void Function(LiveSubscribe) updates) =>
      super.copyWith((message) => updates(message as LiveSubscribe))
          as LiveSubscribe;

  @$core.override
  $pb.BuilderInfo get info_ => _i;

  @$core.pragma('dart2js:noInline')
  @$core.Deprecated('Use LiveSubscribe() / LiveSubscribe.new instead')
  static LiveSubscribe create() => LiveSubscribe._();
  static $pb.GeneratedMessage $_createMessage() => LiveSubscribe._();
  @$core.override
  LiveSubscribe createEmptyInstance() => LiveSubscribe._();
  @$core.pragma('dart2js:noInline')
  static LiveSubscribe getDefault() =>
      _defaultInstance ??= $pb.GeneratedMessage.$_defaultFor<LiveSubscribe>(
          LiveSubscribe.$_createMessage);
  static LiveSubscribe? _defaultInstance;

  @$pb.TagNumber(1)
  $pb.PbList<$core.String> get patientIds => $_getList(0);

  @$pb.TagNumber(2)
  $pb.PbList<$core.String> get wards => $_getList(1);
}

enum LiveEvent_Event {
  telemetry,
  alert,
  deviceStatus,
  subscribed,
  alertCleared,
  notSet
}

/// LiveEvent is a message from the API's live feed to a client.
class LiveEvent extends $pb.GeneratedMessage {
  factory LiveEvent({
    $0.TelemetryFrame? telemetry,
    $1.Alert? alert,
    $2.DeviceStatus? deviceStatus,
    LiveSubscribed? subscribed,
    $1.AlertCleared? alertCleared,
  }) {
    final result = LiveEvent._();
    if (telemetry != null) result.telemetry = telemetry;
    if (alert != null) result.alert = alert;
    if (deviceStatus != null) result.deviceStatus = deviceStatus;
    if (subscribed != null) result.subscribed = subscribed;
    if (alertCleared != null) result.alertCleared = alertCleared;
    return result;
  }

  LiveEvent._();

  factory LiveEvent.fromBuffer($core.List<$core.int> data,
          [$pb.ExtensionRegistry registry = $pb.ExtensionRegistry.EMPTY]) =>
      LiveEvent()..mergeFromBuffer(data, registry);
  factory LiveEvent.fromJson($core.String json,
          [$pb.ExtensionRegistry registry = $pb.ExtensionRegistry.EMPTY]) =>
      LiveEvent()..mergeFromJson(json, registry);

  static const $core.Map<$core.int, LiveEvent_Event> _LiveEvent_EventByTag = {
    1: LiveEvent_Event.telemetry,
    2: LiveEvent_Event.alert,
    3: LiveEvent_Event.deviceStatus,
    4: LiveEvent_Event.subscribed,
    5: LiveEvent_Event.alertCleared,
    0: LiveEvent_Event.notSet
  };
  static final $pb.BuilderInfo _i = $pb.BuilderInfo(
      _omitMessageNames ? '' : 'LiveEvent',
      package: const $pb.PackageName(_omitMessageNames ? '' : 'pulsesync.v1'),
      createEmptyInstance: LiveEvent.$_createMessage)
    ..oo(0, [1, 2, 3, 4, 5])
    ..aOM<$0.TelemetryFrame>(1, _omitFieldNames ? '' : 'telemetry',
        subBuilder: $0.TelemetryFrame.$_createMessage)
    ..aOM<$1.Alert>(2, _omitFieldNames ? '' : 'alert',
        subBuilder: $1.Alert.$_createMessage)
    ..aOM<$2.DeviceStatus>(3, _omitFieldNames ? '' : 'deviceStatus',
        subBuilder: $2.DeviceStatus.$_createMessage)
    ..aOM<LiveSubscribed>(4, _omitFieldNames ? '' : 'subscribed',
        subBuilder: LiveSubscribed.$_createMessage)
    ..aOM<$1.AlertCleared>(5, _omitFieldNames ? '' : 'alertCleared',
        subBuilder: $1.AlertCleared.$_createMessage)
    ..hasRequiredFields = false;

  @$core.Deprecated('See https://github.com/google/protobuf.dart/issues/998.')
  LiveEvent clone() => deepCopy();
  @$core.Deprecated('See https://github.com/google/protobuf.dart/issues/998.')
  LiveEvent copyWith(void Function(LiveEvent) updates) =>
      super.copyWith((message) => updates(message as LiveEvent)) as LiveEvent;

  @$core.override
  $pb.BuilderInfo get info_ => _i;

  @$core.pragma('dart2js:noInline')
  @$core.Deprecated('Use LiveEvent() / LiveEvent.new instead')
  static LiveEvent create() => LiveEvent._();
  static $pb.GeneratedMessage $_createMessage() => LiveEvent._();
  @$core.override
  LiveEvent createEmptyInstance() => LiveEvent._();
  @$core.pragma('dart2js:noInline')
  static LiveEvent getDefault() => _defaultInstance ??=
      $pb.GeneratedMessage.$_defaultFor<LiveEvent>(LiveEvent.$_createMessage);
  static LiveEvent? _defaultInstance;

  @$pb.TagNumber(1)
  @$pb.TagNumber(2)
  @$pb.TagNumber(3)
  @$pb.TagNumber(4)
  @$pb.TagNumber(5)
  LiveEvent_Event whichEvent() => _LiveEvent_EventByTag[$_whichOneof(0)]!;
  @$pb.TagNumber(1)
  @$pb.TagNumber(2)
  @$pb.TagNumber(3)
  @$pb.TagNumber(4)
  @$pb.TagNumber(5)
  void clearEvent() => $_clearField($_whichOneof(0));

  /// A validated frame from a subscribed patient's device.
  @$pb.TagNumber(1)
  $0.TelemetryFrame get telemetry => $_getN(0);
  @$pb.TagNumber(1)
  set telemetry($0.TelemetryFrame value) => $_setField(1, value);
  @$pb.TagNumber(1)
  $core.bool hasTelemetry() => $_has(0);
  @$pb.TagNumber(1)
  void clearTelemetry() => $_clearField(1);
  @$pb.TagNumber(1)
  $0.TelemetryFrame ensureTelemetry() => $_ensure(0);

  /// An alert for a subscribed patient, once per alert_id.
  @$pb.TagNumber(2)
  $1.Alert get alert => $_getN(1);
  @$pb.TagNumber(2)
  set alert($1.Alert value) => $_setField(2, value);
  @$pb.TagNumber(2)
  $core.bool hasAlert() => $_has(1);
  @$pb.TagNumber(2)
  void clearAlert() => $_clearField(2);
  @$pb.TagNumber(2)
  $1.Alert ensureAlert() => $_ensure(1);

  /// A subscribed patient's device connected or disconnected.
  @$pb.TagNumber(3)
  $2.DeviceStatus get deviceStatus => $_getN(2);
  @$pb.TagNumber(3)
  set deviceStatus($2.DeviceStatus value) => $_setField(3, value);
  @$pb.TagNumber(3)
  $core.bool hasDeviceStatus() => $_has(2);
  @$pb.TagNumber(3)
  void clearDeviceStatus() => $_clearField(3);
  @$pb.TagNumber(3)
  $2.DeviceStatus ensureDeviceStatus() => $_ensure(2);

  /// Acknowledges a LiveAuth or LiveSubscribe.
  @$pb.TagNumber(4)
  LiveSubscribed get subscribed => $_getN(3);
  @$pb.TagNumber(4)
  set subscribed(LiveSubscribed value) => $_setField(4, value);
  @$pb.TagNumber(4)
  $core.bool hasSubscribed() => $_has(3);
  @$pb.TagNumber(4)
  void clearSubscribed() => $_clearField(4);
  @$pb.TagNumber(4)
  LiveSubscribed ensureSubscribed() => $_ensure(3);

  /// A subscribed patient's alert condition closed.
  @$pb.TagNumber(5)
  $1.AlertCleared get alertCleared => $_getN(4);
  @$pb.TagNumber(5)
  set alertCleared($1.AlertCleared value) => $_setField(5, value);
  @$pb.TagNumber(5)
  $core.bool hasAlertCleared() => $_has(4);
  @$pb.TagNumber(5)
  void clearAlertCleared() => $_clearField(5);
  @$pb.TagNumber(5)
  $1.AlertCleared ensureAlertCleared() => $_ensure(4);
}

/// LiveSubscribed confirms the connection's subscriptions after an auth or
/// subscribe request: the patients it currently receives events for, and
/// their alert conditions open at that moment. Every event after it is newer
/// than this state.
///
/// A reply too big for one message (16 KiB of protojson) is split into
/// consecutive LiveSubscribed parts, each with some of the patient_ids and
/// open_alerts. Every part but the last has more set; the reply is all the
/// parts together. No Alert or AlertCleared comes between parts, but
/// TelemetryFrame and DeviceStatus events may (#73).
class LiveSubscribed extends $pb.GeneratedMessage {
  factory LiveSubscribed({
    $core.Iterable<$core.String>? patientIds,
    $core.Iterable<$1.Alert>? openAlerts,
    $core.bool? more,
  }) {
    final result = LiveSubscribed._();
    if (patientIds != null) result.patientIds.addAll(patientIds);
    if (openAlerts != null) result.openAlerts.addAll(openAlerts);
    if (more != null) result.more = more;
    return result;
  }

  LiveSubscribed._();

  factory LiveSubscribed.fromBuffer($core.List<$core.int> data,
          [$pb.ExtensionRegistry registry = $pb.ExtensionRegistry.EMPTY]) =>
      LiveSubscribed()..mergeFromBuffer(data, registry);
  factory LiveSubscribed.fromJson($core.String json,
          [$pb.ExtensionRegistry registry = $pb.ExtensionRegistry.EMPTY]) =>
      LiveSubscribed()..mergeFromJson(json, registry);

  static final $pb.BuilderInfo _i = $pb.BuilderInfo(
      _omitMessageNames ? '' : 'LiveSubscribed',
      package: const $pb.PackageName(_omitMessageNames ? '' : 'pulsesync.v1'),
      createEmptyInstance: LiveSubscribed.$_createMessage)
    ..pPS(1, _omitFieldNames ? '' : 'patientIds')
    ..pPM<$1.Alert>(2, _omitFieldNames ? '' : 'openAlerts',
        subBuilder: $1.Alert.$_createMessage)
    ..aOB(3, _omitFieldNames ? '' : 'more')
    ..hasRequiredFields = false;

  @$core.Deprecated('See https://github.com/google/protobuf.dart/issues/998.')
  LiveSubscribed clone() => deepCopy();
  @$core.Deprecated('See https://github.com/google/protobuf.dart/issues/998.')
  LiveSubscribed copyWith(void Function(LiveSubscribed) updates) =>
      super.copyWith((message) => updates(message as LiveSubscribed))
          as LiveSubscribed;

  @$core.override
  $pb.BuilderInfo get info_ => _i;

  @$core.pragma('dart2js:noInline')
  @$core.Deprecated('Use LiveSubscribed() / LiveSubscribed.new instead')
  static LiveSubscribed create() => LiveSubscribed._();
  static $pb.GeneratedMessage $_createMessage() => LiveSubscribed._();
  @$core.override
  LiveSubscribed createEmptyInstance() => LiveSubscribed._();
  @$core.pragma('dart2js:noInline')
  static LiveSubscribed getDefault() =>
      _defaultInstance ??= $pb.GeneratedMessage.$_defaultFor<LiveSubscribed>(
          LiveSubscribed.$_createMessage);
  static LiveSubscribed? _defaultInstance;

  @$pb.TagNumber(1)
  $pb.PbList<$core.String> get patientIds => $_getList(0);

  /// The latest alert of each open condition of those patients, one per
  /// condition (patient, metric, severity and window). A later AlertCleared
  /// with the same alert_id closes it; a later Alert for the same condition
  /// replaces it, unless its hops.detected_at (the worker's clock) is earlier
  /// (#107); for METRIC_DEVICE_CONNECTION, which covers all of a patient's
  /// devices, the latest to arrive replaces it.
  @$pb.TagNumber(2)
  $pb.PbList<$1.Alert> get openAlerts => $_getList(1);

  /// More parts of this reply follow.
  @$pb.TagNumber(3)
  $core.bool get more => $_getBF(2);
  @$pb.TagNumber(3)
  set more($core.bool value) => $_setBool(2, value);
  @$pb.TagNumber(3)
  $core.bool hasMore() => $_has(2);
  @$pb.TagNumber(3)
  void clearMore() => $_clearField(3);
}

const $core.bool _omitFieldNames =
    $core.bool.fromEnvironment('protobuf.omit_field_names');
const $core.bool _omitMessageNames =
    $core.bool.fromEnvironment('protobuf.omit_message_names');

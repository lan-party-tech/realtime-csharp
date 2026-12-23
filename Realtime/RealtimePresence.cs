using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Newtonsoft.Json;
using Newtonsoft.Json.Linq;
using Supabase.Realtime.Channel;
using Supabase.Realtime.Exceptions;
using Supabase.Realtime.Interfaces;
using Supabase.Realtime.Models;
using Supabase.Realtime.Presence;
using Supabase.Realtime.Presence.Responses;
using Supabase.Realtime.Socket;
using static Supabase.Realtime.Constants;
namespace Supabase.Realtime
{
    /// <summary>
    /// Represents a realtime presence client.
    ///
    /// When a client subscribes to a channel, it will immediately receive the channel's latest state in a single message.
    /// Clients are free to come-and-go as they please, and as long as they are all subscribed to the same channel then they will all have the same Presence state as each other.
    /// If a client is suddenly disconnected (for example, they go offline), their state will be automatically removed from the shared state.
    /// </summary>
    /// <typeparam name="TPresenceModel">A model representing expected payload.</typeparam>
    public class RealtimePresence<TPresenceModel> : IRealtimePresence where TPresenceModel : BasePresence
    {
        /// <summary>
        /// The Last State of this Presence instance.
        /// </summary>
        public Dictionary<string, List<TPresenceModel>> LastState { get; private set; } =
            new();

        /// <summary>
        /// The Current State of this Presence instance.
        /// </summary>
        public Dictionary<string, List<TPresenceModel>> CurrentState { get; } = new();

        /// <summary>
        /// Delegate for a presence event that receives the channel's active subscription token and an
        /// isolated snapshot of the committed presence state captured under the channel lifecycle lock.
        /// </summary>
        public delegate void ScopedPresenceSnapshotEventHandler(
            IRealtimePresence sender,
            IRealtimePresence.EventType eventType,
            object? subscriptionToken,
            Dictionary<string, List<TPresenceModel>> snapshot);

        private PresenceOptions _options;
        private readonly RealtimeChannel _channel;
        private readonly JsonSerializerSettings _serializerSettings;

        private readonly ConcurrentDictionary<IRealtimePresence.EventType,
            HandlerList<IRealtimePresence.PresenceEventHandler>> _presenceEventListeners = new();
        private readonly ConcurrentDictionary<IRealtimePresence.EventType,
            HandlerList<IRealtimePresence.ScopedPresenceEventHandler>> _scopedPresenceEventListeners = new();
        private readonly ConcurrentDictionary<IRealtimePresence.EventType,
            HandlerList<ScopedPresenceSnapshotEventHandler>> _scopedPresenceSnapshotEventListeners = new();

        /// <summary>
        /// Initializes a realtime presence helper class.
        /// </summary>
        /// <param name="channel"></param>
        /// <param name="options"></param>
        /// <param name="serializerSettings"></param>
        public RealtimePresence(RealtimeChannel channel, PresenceOptions options,
            JsonSerializerSettings serializerSettings)
        {
            _channel = channel;
            _options = options;
            _serializerSettings = serializerSettings;
        }

        /// <summary>
        /// Add presence event handler for a given event type.
        /// </summary>
        /// <param name="eventType"></param>
        /// <param name="handler"></param>
        public void AddPresenceEventHandler(IRealtimePresence.EventType eventType,
            IRealtimePresence.PresenceEventHandler handler) =>
            _presenceEventListeners
                .GetOrAdd(eventType, _ => new HandlerList<IRealtimePresence.PresenceEventHandler>())
                .Add(handler);

        /// <summary>
        /// Remove an event handler
        /// </summary>
        /// <param name="eventType"></param>
        /// <param name="handler"></param>
        public void RemovePresenceEventHandlers(IRealtimePresence.EventType eventType,
            IRealtimePresence.PresenceEventHandler handler)
        {
            if (_presenceEventListeners.TryGetValue(eventType, out var handlers))
                handlers.Remove(handler);
        }

        /// <summary>
        /// Clears all event handlers for a given type (if specified) or clears all handlers.
        /// </summary>
        /// <param name="eventType"></param>
        public void ClearPresenceEventHandlers(IRealtimePresence.EventType? eventType = null)
        {
            // Lists are emptied in place and never dropped from the map, so a handler
            // registered while this runs cannot land in a list nothing reads any more.
            if (eventType != null)
            {
                if (_presenceEventListeners.TryGetValue(eventType.Value, out var handlers))
                    handlers.Clear();
                return;
            }

            foreach (var registered in _presenceEventListeners.Values)
                registered.Clear();
        }

        /// <summary>
        /// Add a scoped presence event handler for a given event type.
        /// </summary>
        /// <param name="eventType"></param>
        /// <param name="handler"></param>
        public void AddScopedPresenceEventHandler(IRealtimePresence.EventType eventType,
            IRealtimePresence.ScopedPresenceEventHandler handler) =>
            _scopedPresenceEventListeners
                .GetOrAdd(eventType, _ => new HandlerList<IRealtimePresence.ScopedPresenceEventHandler>())
                .Add(handler);

        /// <summary>
        /// Remove a scoped presence event handler.
        /// </summary>
        /// <param name="eventType"></param>
        /// <param name="handler"></param>
        public void RemoveScopedPresenceEventHandlers(IRealtimePresence.EventType eventType,
            IRealtimePresence.ScopedPresenceEventHandler handler)
        {
            if (_scopedPresenceEventListeners.TryGetValue(eventType, out var handlers))
                handlers.Remove(handler);
        }

        /// <summary>
        /// Clears scoped presence event handlers for a given type (if specified) or clears all handlers.
        /// </summary>
        /// <param name="eventType"></param>
        public void ClearScopedPresenceEventHandlers(IRealtimePresence.EventType? eventType = null)
        {
            if (eventType != null)
            {
                if (_scopedPresenceEventListeners.TryGetValue(eventType.Value, out var handlers))
                    handlers.Clear();
                return;
            }

            foreach (var registered in _scopedPresenceEventListeners.Values)
                registered.Clear();
        }

        /// <summary>
        /// Add a scoped presence snapshot event handler for a given event type.
        /// </summary>
        /// <param name="eventType"></param>
        /// <param name="handler"></param>
        public void AddScopedPresenceSnapshotEventHandler(IRealtimePresence.EventType eventType,
            ScopedPresenceSnapshotEventHandler handler) =>
            _scopedPresenceSnapshotEventListeners
                .GetOrAdd(eventType, _ => new HandlerList<ScopedPresenceSnapshotEventHandler>())
                .Add(handler);

        /// <summary>
        /// Remove a scoped presence snapshot event handler.
        /// </summary>
        /// <param name="eventType"></param>
        /// <param name="handler"></param>
        public void RemoveScopedPresenceSnapshotEventHandlers(IRealtimePresence.EventType eventType,
            ScopedPresenceSnapshotEventHandler handler)
        {
            if (_scopedPresenceSnapshotEventListeners.TryGetValue(eventType, out var handlers))
                handlers.Remove(handler);
        }

        /// <summary>
        /// Clears scoped presence snapshot event handlers for a given type (if specified) or clears all handlers.
        /// </summary>
        /// <param name="eventType"></param>
        public void ClearScopedPresenceSnapshotEventHandlers(IRealtimePresence.EventType? eventType = null)
        {
            if (eventType != null)
            {
                if (_scopedPresenceSnapshotEventListeners.TryGetValue(eventType.Value, out var handlers))
                    handlers.Clear();
                return;
            }

            foreach (var registered in _scopedPresenceSnapshotEventListeners.Values)
                registered.Clear();
        }

        private readonly struct PresenceListenerGroup
        {
            public static readonly PresenceListenerGroup Empty = new(
                Array.Empty<IRealtimePresence.PresenceEventHandler>(),
                Array.Empty<IRealtimePresence.ScopedPresenceEventHandler>(),
                Array.Empty<ScopedPresenceSnapshotEventHandler>());

            public readonly IRealtimePresence.PresenceEventHandler[] Legacy;
            public readonly IRealtimePresence.ScopedPresenceEventHandler[] Scoped;
            public readonly ScopedPresenceSnapshotEventHandler[] Snapshot;

            public PresenceListenerGroup(
                IRealtimePresence.PresenceEventHandler[] legacy,
                IRealtimePresence.ScopedPresenceEventHandler[] scoped,
                ScopedPresenceSnapshotEventHandler[] snapshot)
            {
                Legacy = legacy;
                Scoped = scoped;
                Snapshot = snapshot;
            }

            public bool HasSnapshotHandlers => Snapshot is { Length: > 0 };
        }

        private PresenceListenerGroup CaptureListeners(IRealtimePresence.EventType eventType)
        {
            var legacy = _presenceEventListeners.TryGetValue(eventType, out var legacyHandlers)
                ? legacyHandlers.Snapshot
                : Array.Empty<IRealtimePresence.PresenceEventHandler>();
            var scoped = _scopedPresenceEventListeners.TryGetValue(eventType, out var scopedHandlers)
                ? scopedHandlers.Snapshot
                : Array.Empty<IRealtimePresence.ScopedPresenceEventHandler>();
            var snapshot = _scopedPresenceSnapshotEventListeners.TryGetValue(eventType, out var snapshotHandlers)
                ? snapshotHandlers.Snapshot
                : Array.Empty<ScopedPresenceSnapshotEventHandler>();
            return new PresenceListenerGroup(legacy, scoped, snapshot);
        }

        /// <summary>
        /// Notifies listeners of state changes using pre-captured listener snapshots and
        /// revalidating the presence lease before each delivery so a reentrant Rejoin()/Unsubscribe()
        /// cannot deliver a retired presence frame to remaining or newly registered observers.
        /// </summary>
        /// <param name="eventType"></param>
        /// <param name="subscriptionToken"></param>
        /// <param name="committedSnapshot"></param>
        /// <param name="listeners"></param>
        private bool NotifyPresenceEventHandlers(
            IRealtimePresence.EventType eventType,
            object? subscriptionToken,
            Dictionary<string, List<TPresenceModel>>? committedSnapshot,
            PresenceListenerGroup listeners)
        {
            if (listeners.Legacy != null)
            {
                for (var i = 0; i < listeners.Legacy.Length; i++)
                {
                    if (!_channel.IsPresenceTokenCurrent(subscriptionToken))
                        return false;

                    try
                    {
                        listeners.Legacy[i].Invoke(this, eventType);
                    }
                    catch (Exception ex)
                    {
                        LogPresenceObserverFailure(eventType, ex);
                    }
                }
            }

            if (listeners.Scoped != null)
            {
                for (var i = 0; i < listeners.Scoped.Length; i++)
                {
                    if (!_channel.IsPresenceTokenCurrent(subscriptionToken))
                        return false;

                    try
                    {
                        listeners.Scoped[i].Invoke(this, eventType, subscriptionToken);
                    }
                    catch (Exception ex)
                    {
                        LogPresenceObserverFailure(eventType, ex);
                    }
                }
            }

            if (committedSnapshot != null && listeners.Snapshot != null)
            {
                for (var i = 0; i < listeners.Snapshot.Length; i++)
                {
                    if (!_channel.IsPresenceTokenCurrent(subscriptionToken))
                        return false;

                    Dictionary<string, List<TPresenceModel>> snapshotCopy;
                    try
                    {
                        // Always hand each observer an independent deep copy so mutating dictionaries,
                        // lists, or model properties in one observer cannot leak to later observers,
                        // subsequent event types (Sync -> Join -> Leave), or CurrentState.
                        snapshotCopy = CloneSnapshot(committedSnapshot);
                    }
                    catch (Exception ex)
                    {
                        LogPresenceObserverFailure(eventType, ex);
                        continue;
                    }

                    // Revalidate after cloning in case a custom getter, converter, or virtual clone
                    // triggered a reentrant Rejoin()/Unsubscribe() while duplicating the snapshot.
                    if (!_channel.IsPresenceTokenCurrent(subscriptionToken))
                        return false;

                    try
                    {
                        listeners.Snapshot[i].Invoke(this, eventType, subscriptionToken, snapshotCopy);
                    }
                    catch (Exception ex)
                    {
                        LogPresenceObserverFailure(eventType, ex);
                    }
                }
            }

            return _channel.IsPresenceTokenCurrent(subscriptionToken);
        }

        private Dictionary<string, List<TPresenceModel>>? TryCloneCommittedSnapshot(
            Dictionary<string, List<TPresenceModel>>? shallowSnapshot)
        {
            if (shallowSnapshot == null)
                return null;

            try
            {
                return CloneSnapshot(shallowSnapshot);
            }
            catch (Exception ex)
            {
                LogPresenceObserverFailure(IRealtimePresence.EventType.Sync, ex);
                return null;
            }
        }

        private void LogPresenceObserverFailure(IRealtimePresence.EventType eventType, Exception ex)
        {
            try { Debugger.Instance.Log(this, $"Presence observer failed during {eventType} for [{_channel.Topic}].", ex); }
            catch { /* A diagnostic consumer must not abort remaining presence observers. */ }
        }

        private static readonly ConcurrentDictionary<Type, bool> FlatCopySafeCache = new();
        private static readonly Func<Type, bool> IsFlatCopySafeFactory = IsFlatCopySafe;

        private static bool IsFlatCopySafe(Type modelType)
        {
            for (var t = modelType; t != null && t != typeof(object); t = t.BaseType)
            {
                var fields = t.GetFields(BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.DeclaredOnly);
                for (var i = 0; i < fields.Length; i++)
                {
                    var ft = fields[i].FieldType;
                    if (!IsImmutableValueType(ft))
                        return false;
                }
            }

            return true;
        }

        private static bool IsImmutableValueType(Type type)
        {
            if (type.IsPrimitive || type.IsEnum || type == typeof(string)
                || type == typeof(decimal) || type == typeof(DateTime)
                || type == typeof(DateTimeOffset) || type == typeof(TimeSpan)
                || type == typeof(Guid))
                return true;

            var underlying = Nullable.GetUnderlyingType(type);
            return underlying != null && IsImmutableValueType(underlying);
        }

        private TPresenceModel CloneModel(TPresenceModel model)
        {
            var type = model.GetType();
            if (FlatCopySafeCache.GetOrAdd(type, IsFlatCopySafeFactory))
                return (TPresenceModel)model.CloneSnapshotModel();

            var json = JsonConvert.SerializeObject(model, _serializerSettings);
            var copy = JsonConvert.DeserializeObject(json, type, _serializerSettings) as TPresenceModel
                ?? (TPresenceModel)model.CloneSnapshotModel();
            copy.PhoenixRef = model.PhoenixRef;
            copy.PhoenixPrevRef = model.PhoenixPrevRef;
            return copy;
        }

        private Dictionary<string, List<TPresenceModel>> CloneSnapshot(
            Dictionary<string, List<TPresenceModel>> source)
        {
            var copy = new Dictionary<string, List<TPresenceModel>>(source.Count);
            foreach (var entry in source)
            {
                var list = new List<TPresenceModel>(entry.Value.Count);
                for (var i = 0; i < entry.Value.Count; i++)
                {
                    var item = entry.Value[i];
                    if (item != null)
                        list.Add(CloneModel(item));
                }
                copy[entry.Key] = list;
            }
            return copy;
        }

        /// <summary>
        /// Called by <see cref="RealtimeChannel"/> when it receives a <c>presence_state</c> message.
        /// Parses outside locks, then validates the subscription lease and commits <see cref="CurrentState"/>
        /// under the channel lifecycle lock so a retired frame cannot overwrite a newer attempt's roster.
        /// </summary>
        /// <param name="response"></param>
        void IRealtimePresence.TriggerSync(SocketResponse response)
        {
            if (response?.Json == null)
                return;

            // Classify full snapshots vs diffs by the wire event so a presence key named
            // "joins" or "leaves" in presence_state can never misclassify the snapshot as a diff.
            var isDiff = string.Equals(response._event, ChannelEventPresenceDiff, StringComparison.Ordinal)
                || (response._event == null && (response.Payload?.Joins != null || response.Payload?.Leaves != null));
            if (isDiff)
            {
                PresenceDiffPayload<TPresenceModel>? diffPayload;
                try
                {
                    diffPayload = JsonConvert.DeserializeObject<RealtimePresenceDiff<TPresenceModel>>(
                        response.Json, _serializerSettings)?.Payload;
                }
                catch (Exception ex)
                {
                    Debugger.Instance.Log(this, "Failed to deserialize presence sync diff; retrying with per-member isolation.", ex);
                    diffPayload = TryParsePresenceDiffWithIsolation(response.Json);
                }

                if (diffPayload == null)
                    return;

                if (TryCommitDiff(
                    response.SubscriptionLease,
                    diffPayload,
                    includeJoin: false,
                    includeLeave: false,
                    out var diffSnapshot,
                    out var syncListeners,
                    out _,
                    out _))
                    NotifyPresenceEventHandlers(IRealtimePresence.EventType.Sync, response.SubscriptionLease, diffSnapshot, syncListeners);
                return;
            }

            Dictionary<string, PresenceStatePayload<TPresenceModel>>? statePayload;
            try
            {
                statePayload = JsonConvert.DeserializeObject<PresenceStateSocketResponse<TPresenceModel>>(
                    response.Json, _serializerSettings)?.Payload;
            }
            catch (Exception ex)
            {
                // Isolate malformed member metadata so one bad entry cannot leave the initial
                // snapshot uncommitted and permanently block all subsequent presence diffs.
                Debugger.Instance.Log(this, "Failed to deserialize presence_state; retrying with per-member isolation.", ex);
                statePayload = TryParsePresenceStateWithIsolation(response.Json);
            }

            if (statePayload == null)
                return;

            if (TryCommitFullState(response.SubscriptionLease, statePayload, out var snapshot, out var stateSyncListeners))
                NotifyPresenceEventHandlers(IRealtimePresence.EventType.Sync, response.SubscriptionLease, snapshot, stateSyncListeners);
        }

        /// <summary>
        /// Triggers a diff comparison and emits events accordingly.
        /// </summary>
        /// <param name="response"></param>
        /// <exception cref="ArgumentException"></exception>
        void IRealtimePresence.TriggerDiff(SocketResponse response)
        {
            if (response == null || response.Json == null)
                throw new ArgumentException("Expected parsable JSON response.");

            PresenceDiffPayload<TPresenceModel>? diffPayload;
            try
            {
                diffPayload = JsonConvert.DeserializeObject<RealtimePresenceDiff<TPresenceModel>>(
                    response.Json, _serializerSettings)?.Payload;
            }
            catch (Exception ex)
            {
                Debugger.Instance.Log(this, "Failed to deserialize presence_diff; retrying with per-member isolation.", ex);
                diffPayload = TryParsePresenceDiffWithIsolation(response.Json);
            }

            if (diffPayload == null) return;

            var includeJoin = diffPayload.Joins is { Count: > 0 };
            var includeLeave = diffPayload.Leaves is { Count: > 0 };
            if (!TryCommitDiff(
                response.SubscriptionLease,
                diffPayload,
                includeJoin,
                includeLeave,
                out var committedSnapshot,
                out var syncListeners,
                out var joinListeners,
                out var leaveListeners))
                return;

            if (!NotifyPresenceEventHandlers(IRealtimePresence.EventType.Sync, response.SubscriptionLease, committedSnapshot, syncListeners))
                return;

            if (includeJoin
                && !NotifyPresenceEventHandlers(IRealtimePresence.EventType.Join, response.SubscriptionLease, committedSnapshot, joinListeners))
                return;

            if (includeLeave)
                NotifyPresenceEventHandlers(IRealtimePresence.EventType.Leave, response.SubscriptionLease, committedSnapshot, leaveListeners);
        }

        private Dictionary<string, PresenceStatePayload<TPresenceModel>>? TryParsePresenceStateWithIsolation(string json)
        {
            try
            {
                using var sr = new StringReader(json);
                using var reader = new JsonTextReader(sr)
                {
                    DateParseHandling = _serializerSettings.DateParseHandling,
                    FloatParseHandling = _serializerSettings.FloatParseHandling,
                    MaxDepth = _serializerSettings.MaxDepth,
                };
                if (JToken.Load(reader) is not JObject root || root["payload"] is not JObject payloadObj)
                    return null;

                var serializer = JsonSerializer.Create(_serializerSettings);
                var recovered = new Dictionary<string, PresenceStatePayload<TPresenceModel>>();
                foreach (var prop in payloadObj.Properties())
                {
                    if (prop.Value is not JObject memberObj || memberObj["metas"] is not JArray metasArray)
                    {
                        Debugger.Instance.Log(this, "Skipping malformed presence member entry in presence_state.");
                        continue;
                    }

                    var validMetas = ParseMetasWithIsolation(metasArray, serializer);
                    if (validMetas.Count > 0)
                    {
                        recovered[prop.Name] = new PresenceStatePayload<TPresenceModel> { Metas = validMetas };
                    }
                }

                return recovered;
            }
            catch (Exception ex)
            {
                Debugger.Instance.Log(this, "Failed to isolate presence_state payload.", ex);
                return null;
            }
        }

        private PresenceDiffPayload<TPresenceModel>? TryParsePresenceDiffWithIsolation(string json)
        {
            try
            {
                using var sr = new StringReader(json);
                using var reader = new JsonTextReader(sr)
                {
                    DateParseHandling = _serializerSettings.DateParseHandling,
                    FloatParseHandling = _serializerSettings.FloatParseHandling,
                    MaxDepth = _serializerSettings.MaxDepth,
                };
                if (JToken.Load(reader) is not JObject root || root["payload"] is not JObject payloadObj)
                    return null;

                var serializer = JsonSerializer.Create(_serializerSettings);
                var joins = payloadObj["joins"] is JObject joinsObj
                    ? ParsePresenceDiffEntriesWithIsolation(joinsObj, serializer)
                    : null;
                var leaves = payloadObj["leaves"] is JObject leavesObj
                    ? ParsePresenceDiffEntriesWithIsolation(leavesObj, serializer)
                    : null;

                if (joins == null && leaves == null)
                    return null;

                return new PresenceDiffPayload<TPresenceModel>
                {
                    Joins = joins,
                    Leaves = leaves,
                };
            }
            catch (Exception ex)
            {
                Debugger.Instance.Log(this, "Failed to isolate presence_diff payload.", ex);
                return null;
            }
        }

        private Dictionary<string, PresenceDiffPayloadMeta<TPresenceModel>> ParsePresenceDiffEntriesWithIsolation(
            JObject entriesObj,
            JsonSerializer serializer)
        {
            var recovered = new Dictionary<string, PresenceDiffPayloadMeta<TPresenceModel>>();
            foreach (var prop in entriesObj.Properties())
            {
                if (prop.Value is not JObject memberObj || memberObj["metas"] is not JArray metasArray)
                {
                    Debugger.Instance.Log(this, "Skipping malformed presence member entry in presence_diff.");
                    continue;
                }

                var validMetas = ParseMetasWithIsolation(metasArray, serializer);
                if (validMetas.Count > 0)
                {
                    recovered[prop.Name] = new PresenceDiffPayloadMeta<TPresenceModel> { Metas = validMetas };
                }
            }

            return recovered;
        }

        private List<TPresenceModel> ParseMetasWithIsolation(JArray metasArray, JsonSerializer serializer)
        {
            var validMetas = new List<TPresenceModel>(metasArray.Count);
            for (var i = 0; i < metasArray.Count; i++)
            {
                try
                {
                    var parsed = metasArray[i].ToObject<TPresenceModel>(serializer);
                    if (parsed != null)
                        validMetas.Add(parsed);
                }
                catch (Exception metaEx)
                {
                    Debugger.Instance.Log(this, "Skipping malformed presence member metadata.", metaEx);
                }
            }

            return validMetas;
        }

        private readonly object _trackedPayloadLock = new();
        private readonly HashSet<long> _pendingTrackSequences = new();
        private JObject? _lastConfirmedTrackedPayload;
        private bool _lastConfirmedTrackedUnparsed;
        private object? _lastConfirmedSubscriptionToken;
        private int _lastConfirmedJoinAttempt = -1;
        private long _trackSequence;
        private long _lastConfirmedTrackSequence;

        private (JObject? CorrelationSnapshot, JRaw? WirePayload) SnapshotTrackedPayload(object? payload)
        {
            if (payload == null)
                return (null, null);
            try
            {
                var json = JsonConvert.SerializeObject(payload, _serializerSettings);
                return (ParseCorrelationSnapshot(json), new JRaw(json));
            }
            catch
            {
                return payload is JObject existing ? (existing.DeepClone() as JObject, null) : (null, null);
            }
        }

        private static JObject? ParseCorrelationSnapshot(string json) =>
            PrecisionJsonReader.TryParseJObject(json, out var parsed) ? parsed : null;

        /// <summary>
        /// "Tracks" an event, used with <see cref="Presence"/>.
        /// </summary>
        /// <param name="payload"></param>
        /// <param name="timeoutMs"></param>
        public Task<Push> Track(object? payload, int timeoutMs = DefaultTimeout)
        {
            var (payloadSnapshot, wireRaw) = SnapshotTrackedPayload(payload);
            var correlationParseFailed = payload != null && payloadSnapshot == null;
            var wirePayload = (object?)wireRaw ?? (payload is JToken token ? token.DeepClone() : payload);
            var push = new Push(_channel.Socket, _channel, ChannelEventPresence, "track",
                new Dictionary<string, object?> { { "event", "track" }, { "payload", wirePayload } }, timeoutMs);
            if (correlationParseFailed)
                push.DisablePresenceDiffAckFallback();

            var tcs = new TaskCompletionSource<Push>();

            long AdmitTrackLocked(long supersededSeq)
            {
                lock (_trackedPayloadLock)
                {
                    if (supersededSeq != 0)
                        _pendingTrackSequences.Remove(supersededSeq);

                    var assigned = ++_trackSequence;
                    _pendingTrackSequences.Add(assigned);
                    return assigned;
                }
            }

            void SettleTrack(Push.AdmissionSettlement settlement)
            {
                var succeeded = settlement.Response != null
                    && !TryReadPresenceReplyError(settlement.Response, "track", out _);

                lock (_trackedPayloadLock)
                {
                    _pendingTrackSequences.Remove(settlement.AdmissionSequence);
                    if (succeeded && settlement.AdmissionSequence > _lastConfirmedTrackSequence)
                    {
                        if (_channel.IsConfirmedPresenceSubscriptionCurrent(
                            settlement.TransmittedSubscriptionToken,
                            settlement.TransmittedJoinAttempt))
                        {
                            _lastConfirmedTrackSequence = settlement.AdmissionSequence;
                            _lastConfirmedTrackedPayload = payloadSnapshot;
                            _lastConfirmedTrackedUnparsed = correlationParseFailed;
                            _lastConfirmedSubscriptionToken = settlement.TransmittedSubscriptionToken;
                            _lastConfirmedJoinAttempt = settlement.TransmittedJoinAttempt;
                        }
                    }
                }
            }

            void Handler(IRealtimePush<RealtimeChannel, SocketResponse> chanel, SocketResponse response)
            {
                if (TryReadPresenceReplyError(response, "track", out var error))
                {
                    tcs.TrySetException(error!);
                    return;
                }

                tcs.TrySetResult(push);
            }

            push.AddMessageReceivedHandler(Handler);

            push.OnTimeout += (sender, args) =>
            {
                if (sender is Push p)
                    tcs.TrySetException(new RealtimeException($"Failed to send push [{p.Ref}])")
                    { Reason = FailureHint.Reason.PushTimeout });
            };

            push.OnCancelled += (_, _) =>
                tcs.TrySetException(new RealtimeException("Channel closed before presence track was sent."));

            // Bind per-admission sequence assignment and settlement directly to Push's internal
            // lifecycle (independent of public clearable handlers, Cancel(), or concurrent Resend()).
            push.OnAdmittedLocked = AdmitTrackLocked;
            push.OnAdmissionSettled = SettleTrack;

            try
            {
                _channel.Enqueue(push);
            }
            catch
            {
                push.Abort();
                throw;
            }

            return tcs.Task;
        }

        /// <summary>
        /// Untracks an event.
        /// </summary>
        public Task<Push> Untrack()
        {
            var push = new Push(_channel.Socket, _channel, ChannelEventPresence, "untrack",
                new Dictionary<string, object?> { { "event", "untrack" } });

            var tcs = new TaskCompletionSource<Push>();

            long AdmitUntrackLocked(long _)
            {
                JObject? confirmedSnapshot;
                bool disableDiffFallback;
                long assigned;
                lock (_trackedPayloadLock)
                {
                    assigned = ++_trackSequence;
                    confirmedSnapshot = _lastConfirmedTrackedPayload;
                    var hasCurrentConfirmedSubscription = confirmedSnapshot != null
                        && _channel.IsConfirmedPresenceSubscriptionCurrent(
                            _lastConfirmedSubscriptionToken,
                            _lastConfirmedJoinAttempt);
                    // Disable fallback diff ack whenever there is no confirmed tracked payload
                    // for the current subscription (e.g. first Track() rejected, never tracked,
                    // or channel reconnected/rejoined since the last confirmed Track), the
                    // confirmed track could not be parsed, or any Track() is still unresolved.
                    disableDiffFallback = !hasCurrentConfirmedSubscription
                        || _lastConfirmedTrackedUnparsed
                        || _pendingTrackSequences.Count > 0;
                }

                if (disableDiffFallback)
                    push.DisablePresenceDiffAckFallback();
                else
                    push.SetPresenceCorrelation(confirmedSnapshot, sessionKeysOnly: true);

                return assigned;
            }

            void SettleUntrack(Push.AdmissionSettlement settlement)
            {
                if (settlement.Response == null
                    || TryReadPresenceReplyError(settlement.Response, "untrack", out _))
                    return;

                lock (_trackedPayloadLock)
                {
                    if (settlement.AdmissionSequence > _lastConfirmedTrackSequence
                        && _channel.IsConfirmedPresenceSubscriptionCurrent(
                            settlement.TransmittedSubscriptionToken,
                            settlement.TransmittedJoinAttempt))
                    {
                        _lastConfirmedTrackSequence = settlement.AdmissionSequence;
                        _lastConfirmedTrackedPayload = null;
                        _lastConfirmedTrackedUnparsed = false;
                        _lastConfirmedSubscriptionToken = null;
                        _lastConfirmedJoinAttempt = -1;
                    }
                }
            }

            void Handler(IRealtimePush<RealtimeChannel, SocketResponse> chanel, SocketResponse response)
            {
                if (TryReadPresenceReplyError(response, "untrack", out var error))
                {
                    tcs.TrySetException(error!);
                    return;
                }

                tcs.TrySetResult(push);
            }

            push.AddMessageReceivedHandler(Handler);

            push.OnTimeout += (sender, args) =>
            {
                if (sender is Push p)
                    tcs.TrySetException(new RealtimeException($"Failed to send push [{p.Ref}])")
                    { Reason = FailureHint.Reason.PushTimeout });
            };

            push.OnCancelled += (_, _) =>
                tcs.TrySetException(new RealtimeException("Channel closed before presence untrack was sent."));

            push.OnAdmittedLocked = AdmitUntrackLocked;
            push.OnAdmissionSettled = SettleUntrack;
            _channel.Enqueue(push);
            return tcs.Task;
        }

        private static bool TryReadPresenceReplyError(SocketResponse response, string operation, out RealtimeException? error)
        {
            error = null;
            if (response._event != ChannelEventReply)
                return false;

            var status = RealtimeChannel.TryReadReplyStatus(response);

            if (string.Equals(status, PhoenixStatusOk, StringComparison.OrdinalIgnoreCase))
                return false;

            // Emit only a sanitized structured category so wire payload/reason text cannot leak into logs.
            var category = string.IsNullOrWhiteSpace(status)
                ? "missing_status"
                : string.Equals(status, PhoenixStatusError, StringComparison.OrdinalIgnoreCase)
                    ? "rejected"
                    : "unexpected_status";
            error = new RealtimeException($"Presence {operation} failed ({category}).");
            return true;
        }

        private bool TryCommitFullState(
            object? subscriptionToken,
            Dictionary<string, PresenceStatePayload<TPresenceModel>> payload,
            out Dictionary<string, List<TPresenceModel>>? committedSnapshot,
            out PresenceListenerGroup syncListeners)
        {
            Dictionary<string, List<TPresenceModel>>? shallowSnapshot = null;
            PresenceListenerGroup capturedSync = PresenceListenerGroup.Empty;
            var committed = _channel.TryCommitPresenceState(subscriptionToken, isFullState: true, () =>
            {
                LastState = new Dictionary<string, List<TPresenceModel>>(CurrentState);
                // presence_state is the authoritative full roster (sent on join and rejoin) —
                // drop stale entries such as members who left while this client was disconnected,
                // otherwise they linger forever because their leave diff was never received.
                CurrentState.Clear();
                foreach (var item in payload)
                {
                    if (item.Value?.Metas != null)
                        CurrentState[item.Key] = new List<TPresenceModel>(item.Value.Metas);
                }
                capturedSync = CaptureListeners(IRealtimePresence.EventType.Sync);
                // Capture only an infallible shallow list snapshot inside the commit lock so a
                // throwing CloneModel/getter/converter can never abort readiness commitment.
                if (capturedSync.HasSnapshotHandlers)
                    shallowSnapshot = CopyCurrentStateReferencesLocked();
            });
            syncListeners = capturedSync;
            committedSnapshot = committed ? TryCloneCommittedSnapshot(shallowSnapshot) : null;
            return committed;
        }

        private bool TryCommitDiff(
            object? subscriptionToken,
            PresenceDiffPayload<TPresenceModel> payload,
            bool includeJoin,
            bool includeLeave,
            out Dictionary<string, List<TPresenceModel>>? committedSnapshot,
            out PresenceListenerGroup syncListeners,
            out PresenceListenerGroup joinListeners,
            out PresenceListenerGroup leaveListeners)
        {
            Dictionary<string, List<TPresenceModel>>? shallowSnapshot = null;
            var capturedSync = PresenceListenerGroup.Empty;
            var capturedJoin = PresenceListenerGroup.Empty;
            var capturedLeave = PresenceListenerGroup.Empty;
            var committed = _channel.TryCommitPresenceState(subscriptionToken, isFullState: false, () =>
            {
                LastState = new Dictionary<string, List<TPresenceModel>>(CurrentState);

                // Apply ref-less leaves before joins for compatibility with synthetic diffs that omit phx_ref.
                if (payload.Leaves != null)
                {
                    foreach (var item in payload.Leaves)
                    {
                        if (!HasAnyPhoenixRef(item.Value?.Metas))
                            CurrentState.Remove(item.Key);
                    }
                }

                // Merge joins per-key by PhoenixRef (matching Phoenix Presence.syncDiff) so overlapping
                // connections under the same presence key preserve existing metas until their own leave arrives.
                if (payload.Joins != null)
                {
                    foreach (var item in payload.Joins)
                    {
                        var joiningMetas = item.Value?.Metas;
                        if (joiningMetas == null || joiningMetas.Count == 0)
                            continue;

                        if (!CurrentState.TryGetValue(item.Key, out var existing)
                            || existing.Count == 0
                            || !HasAnyPhoenixRef(joiningMetas))
                        {
                            CurrentState[item.Key] = new List<TPresenceModel>(joiningMetas);
                            continue;
                        }

                        var replacedRefs = new HashSet<string>(StringComparer.Ordinal);
                        for (var i = 0; i < joiningMetas.Count; i++)
                        {
                            var meta = joiningMetas[i];
                            if (!string.IsNullOrEmpty(meta?.PhoenixRef))
                                replacedRefs.Add(meta!.PhoenixRef!);
                            if (!string.IsNullOrEmpty(meta?.PhoenixPrevRef))
                                replacedRefs.Add(meta!.PhoenixPrevRef!);
                        }

                        // Place newly joined metas ahead of surviving older metas so consumers that pick the first
                        // matching entry on equal session identity (such as same-nonce reconnects with updated
                        // voice/stream/editing metadata) see the freshest metadata immediately.
                        var merged = new List<TPresenceModel>(existing.Count + joiningMetas.Count);
                        for (var i = 0; i < joiningMetas.Count; i++)
                        {
                            if (joiningMetas[i] != null)
                                merged.Add(joiningMetas[i]);
                        }

                        for (var i = 0; i < existing.Count; i++)
                        {
                            var prior = existing[i];
                            if (prior == null)
                                continue;
                            if (!string.IsNullOrEmpty(prior.PhoenixRef) && replacedRefs.Contains(prior.PhoenixRef!))
                                continue;
                            merged.Add(prior);
                        }

                        CurrentState[item.Key] = merged;
                    }
                }

                // Apply ref-scoped leaves after joins: remove only the specific leaving PhoenixRef(s),
                // preserving any surviving replacement connection under the same presence key.
                if (payload.Leaves != null)
                {
                    foreach (var item in payload.Leaves)
                    {
                        var leavingMetas = item.Value?.Metas;
                        if (!HasAnyPhoenixRef(leavingMetas) || !CurrentState.TryGetValue(item.Key, out var existing))
                            continue;

                        var leavingRefs = new HashSet<string>(StringComparer.Ordinal);
                        for (var i = 0; i < leavingMetas!.Count; i++)
                        {
                            var phxRef = leavingMetas[i]?.PhoenixRef;
                            if (!string.IsNullOrEmpty(phxRef))
                                leavingRefs.Add(phxRef!);
                        }

                        var remaining = new List<TPresenceModel>(existing.Count);
                        for (var i = 0; i < existing.Count; i++)
                        {
                            var entry = existing[i];
                            if (entry == null)
                                continue;
                            if (!string.IsNullOrEmpty(entry.PhoenixRef) && leavingRefs.Contains(entry.PhoenixRef!))
                                continue;
                            remaining.Add(entry);
                        }

                        if (remaining.Count == 0)
                            CurrentState.Remove(item.Key);
                        else
                            CurrentState[item.Key] = remaining;
                    }
                }

                capturedSync = CaptureListeners(IRealtimePresence.EventType.Sync);
                if (includeJoin)
                    capturedJoin = CaptureListeners(IRealtimePresence.EventType.Join);
                if (includeLeave)
                    capturedLeave = CaptureListeners(IRealtimePresence.EventType.Leave);

                if (capturedSync.HasSnapshotHandlers
                    || capturedJoin.HasSnapshotHandlers
                    || capturedLeave.HasSnapshotHandlers)
                    shallowSnapshot = CopyCurrentStateReferencesLocked();
            });
            syncListeners = capturedSync;
            joinListeners = capturedJoin;
            leaveListeners = capturedLeave;
            committedSnapshot = committed ? TryCloneCommittedSnapshot(shallowSnapshot) : null;
            return committed;
        }

        private static bool HasAnyPhoenixRef(List<TPresenceModel>? metas)
        {
            if (metas == null || metas.Count == 0)
                return false;

            for (var i = 0; i < metas.Count; i++)
            {
                if (!string.IsNullOrEmpty(metas[i]?.PhoenixRef))
                    return true;
            }

            return false;
        }

        private Dictionary<string, List<TPresenceModel>> CopyCurrentStateReferencesLocked()
        {
            var snapshot = new Dictionary<string, List<TPresenceModel>>(CurrentState.Count);
            foreach (var entry in CurrentState)
            {
                if (entry.Value is { Count: > 0 })
                {
                    var list = new List<TPresenceModel>(entry.Value.Count);
                    for (var i = 0; i < entry.Value.Count; i++)
                    {
                        var item = entry.Value[i];
                        if (item != null)
                            list.Add(item);
                    }
                    if (list.Count > 0)
                        snapshot[entry.Key] = list;
                }
            }
            return snapshot;
        }
    }
}

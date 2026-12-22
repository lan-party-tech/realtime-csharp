using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.Net.WebSockets;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Newtonsoft.Json;
using Supabase.Core.Extensions;
using Supabase.Realtime.Exceptions;
using Supabase.Realtime.Interfaces;
using Supabase.Realtime.Socket;
using Websocket.Client;
using static Supabase.Realtime.Constants;
#if NETSTANDARD2_0
using Websocket.Client.Models;
#endif
namespace Supabase.Realtime
{
    /// <summary>
    /// Socket connection handler.
    /// </summary>
    public class RealtimeSocket : IDisposable, IRealtimeSocket
    {
        internal sealed class TransportSession
        {
            public readonly long Generation;
            public readonly WebSocket Socket;
            public readonly CancellationTokenSource SendCts = new();
            public volatile bool Active = true;
            private readonly object _receiveLock = new();
            private long _nextReceiveSequence;
            private long _nextDispatchSequence;
            private bool _isDispatchingReceive;
            private Dictionary<long, (long Sequence, string RawText, SocketResponse? Decoded)>? _pendingReceives;

            public TransportSession(long generation, WebSocket socket)
            {
                Generation = generation;
                Socket = socket;
            }

            public long CurrentReceiveSequence
            {
                get
                {
                    lock (_receiveLock)
                        return _nextReceiveSequence;
                }
            }

            public bool TryAllocateReceiveSequence(out long sequence)
            {
                lock (_receiveLock)
                {
                    if (!Active)
                    {
                        sequence = 0;
                        return false;
                    }

                    sequence = _nextReceiveSequence++;
                    return true;
                }
            }

            public bool TryBeginOrBufferReceive(long sequence, string rawText, SocketResponse? decoded)
            {
                lock (_receiveLock)
                {
                    if (!Active)
                    {
                        _pendingReceives?.Clear();
                        return false;
                    }

                    if (_isDispatchingReceive || sequence != _nextDispatchSequence)
                    {
                        _pendingReceives ??= new Dictionary<long, (long Sequence, string RawText, SocketResponse? Decoded)>();
                        _pendingReceives[sequence] = (sequence, rawText, decoded);
                        return false;
                    }

                    _isDispatchingReceive = true;
                    return true;
                }
            }

            public bool TryAdvanceReceive(out (long Sequence, string RawText, SocketResponse? Decoded) next)
            {
                lock (_receiveLock)
                {
                    _nextDispatchSequence++;
                    if (!Active)
                    {
                        _pendingReceives?.Clear();
                        _isDispatchingReceive = false;
                        next = default;
                        return false;
                    }

                    if (_pendingReceives != null && _pendingReceives.TryGetValue(_nextDispatchSequence, out next))
                    {
                        _pendingReceives.Remove(_nextDispatchSequence);
                        return true;
                    }

                    _isDispatchingReceive = false;
                    next = default;
                    return false;
                }
            }

            public void Invalidate()
            {
                Active = false;
                lock (_receiveLock)
                {
                    _pendingReceives?.Clear();
                }
                try { SendCts.Cancel(); }
                catch (ObjectDisposedException) { /* Already disposed. */ }
            }
        }

        /// <summary>
        /// Returns whether or not the connection is alive.
        /// </summary>
        public virtual bool IsConnected =>
            Volatile.Read(ref _activeSession) is { Active: true } session && session.Socket.State == WebSocketState.Open;

        /// <summary>
        /// The Socket Endpoint
        /// </summary>
        private string EndpointUrl
        {
            get
            {
                var optionParameters = _options.EffectiveParameters;
                var parameters = new Dictionary<string, string?>
            {
                { "token", optionParameters.Token },
                { "apikey", optionParameters.ApiKey },
                { "vsn", "1.0.0" }
            };

                return string.Format($"{_endpoint}?{Utils.QueryString(parameters)}");
            }
        }

        private string SafeEndpointForLog
        {
            get
            {
                var queryIndex = _endpoint.IndexOf('?');
                return queryIndex >= 0 ? _endpoint.Substring(0, queryIndex) : _endpoint;
            }
        }

        /// <inheritdoc />
        public Func<Dictionary<string, string>>? GetHeaders { get; set; }

        /// <summary>
        /// Shortcut property that merges <see cref="GetHeaders"/> with <see cref="_options"/>
        /// Headers specified in <see cref="_options"/> take precedence over <see cref="GetHeaders"/>
        /// </summary>
        internal Dictionary<string, string> Headers
        {
            get
            {
                var merged = _options.BuildEffectiveHeaders(GetHeaders?.Invoke());
                if (!merged.ContainsKey("X-Client-Info"))
                    merged["X-Client-Info"] = Core.Util.GetAssemblyVersion(typeof(Client));
                return merged;
            }
        }

        private readonly HandlerList<IRealtimeSocket.StateEventHandler> _socketEventHandlers = new();
        private readonly HandlerList<IRealtimeSocket.MessageEventHandler> _messageEventHandlers = new();
        private readonly HandlerList<IRealtimeSocket.HeartbeatEventHandler> _heartbeatEventHandlers = new();
        private readonly HandlerList<IRealtimeSocket.ErrorEventHandler> _errorEventHandlers = new();

        private readonly string _endpoint;
        private readonly ClientOptions _options;
        private readonly WebsocketClient _connection;

        private CancellationTokenSource? _heartbeatTokenSource;

        private bool _hasSuccessfullyConnectedOnce;
        private (TransportSession Session, string Ref)? _pendingHeartbeat;

        private readonly struct QueuedSend
        {
            public readonly SocketRequest Request;
            public readonly TransportSession? Session;

            public QueuedSend(SocketRequest request, TransportSession? session)
            {
                Request = request;
                Session = session;
            }
        }

        private readonly object _bufferLock = new();
        // Serializes transport activation/invalidation with heartbeat-timeout reconnect initiation.
        private readonly object _reconnectGate = new();
        // Fast bookkeeping lock for session identity and topic join refs; NEVER held across network I/O.
        private readonly object _transportStateLock = new();
        internal object TransportStateLock => _transportStateLock;
        // Serializes direct WebSocket.SendAsync writes and _sendByteBuffer reuse on the background send path.
        private readonly object _socketWriteLock = new();
        private readonly Dictionary<string, string> _activeTopicJoinRefs = new();
        private readonly Dictionary<string, (TransportSession Session, string JoinRef)> _pendingTopicJoinRefs = new();
        private readonly Dictionary<(string Topic, string JoinRef), List<Action<string>>> _topicJoinRefClearedCallbacks = new();
        private readonly Dictionary<(string Topic, string LeaveRef), (TransportSession Session, string JoinRef)> _pendingLeaves = new();
        private readonly Dictionary<(string Topic, string LeaveRef), System.Threading.Timer> _pendingLeaveTimers = new();
        private readonly Dictionary<(string Topic, string JoinRef), System.Threading.Timer> _leaveExpiryTimers = new();
        private readonly HashSet<(string Topic, string JoinRef)> _expiredOrphanedJoinRefs = new();
        private const int MaxRetainedSendByteBufferLength = 64 * 1024;
        internal int LeaveAckCloseGraceMs { get; set; } = 150;
        internal int PendingLeaveTimeoutMs { get; set; } = DefaultTimeout;
        internal Action<Action>? ScheduleLeaveAckExpiryForTest { get; set; }
        internal Action<Action>? SchedulePendingLeaveExpiryForTest { get; set; }
        internal Action? ReconnectTransportForTest { get; set; }
        private long _connectionGeneration = 1;
        private WebSocket? _factoryWebSocket;
        private TransportSession? _activeSession;
        internal TransportSession? ActiveSession => Volatile.Read(ref _activeSession);
        private byte[] _sendByteBuffer = new byte[4096];
        private readonly List<SocketRequest> _buffer = new();
        private readonly ConcurrentQueue<QueuedSend> _sendQueue = new();
        private readonly object _drainStateLock = new();
        private bool _drainWaitingForCallback;
        private TransportSession? _drainWaitingSession;
        private long _drainWaitingEpoch;
        private long _drainEpoch;
        private int _sendDrainActive;
        private static readonly WaitCallback DrainSendQueueCallback = state => ((RealtimeSocket)state!).DrainSendQueue();
        private bool _isReconnecting;
        private int _reconnectionAttempts = 0;
        private long _msgRef;

        /// <summary>
        /// Initializes this Socket instance.
        /// </summary>
        /// <param name="endpoint"></param>
        /// <param name="options"></param>
        public RealtimeSocket(string endpoint, ClientOptions options)
        {
            _endpoint = $"{endpoint}/{TransportWebsocket}";
            _options = options;

            _connection = new WebsocketClient(new Uri(EndpointUrl), () =>
            {
                var socket = new ClientWebSocket();
                if (!RuntimeInformation.IsOSPlatform(OSPlatform.Create("BROWSER")))
                {
                    foreach (var header in Headers)
                        socket.Options.SetRequestHeader(header.Key, header.Value);
                }

                Volatile.Write(ref _factoryWebSocket, socket);
                return socket;
            });
        }

        void IDisposable.Dispose()
        {
            _heartbeatTokenSource?.Cancel();
            DisposeConnection();
        }

        /// <summary>
        /// Connects to a socket server and registers event listeners.
        /// </summary>
        public async Task Connect()
        {
            if (_connection.IsRunning) return;

            _connection.Url = new Uri(EndpointUrl);
            _connection.ReconnectTimeout = _options.ReconnectAfterInterval(_reconnectionAttempts);
            _connection.ErrorReconnectTimeout = TimeSpan.FromSeconds(30);

            _connection.ReconnectionHappened.Subscribe(HandleSocketReconnectionHappened);
            _connection.DisconnectionHappened.Subscribe(HandleSocketDisconnectionHappened);
            _connection.MessageReceived.Subscribe(HandleSocketMessage);

            await _connection.StartOrFail();
        }

        /// <summary>
        /// Disconnects from the socket server.
        /// </summary>
        /// <param name="code"></param>
        /// <param name="reason"></param>
        public void Disconnect(WebSocketCloseStatus code = WebSocketCloseStatus.NormalClosure, string reason = "")
        {
            InvalidateTransportConnection();
            _heartbeatTokenSource?.Cancel();
            _connection.Stop(code, reason);
        }

        #region Event Listeners

        /// <summary>
        /// Adds a listener to be notified when the socket state changes.
        /// </summary>
        /// <param name="handler"></param>
        public void AddStateChangedHandler(IRealtimeSocket.StateEventHandler handler) =>
            _socketEventHandlers.Add(handler);

        /// <summary>
        /// Removes a specified listener from socket state changes.
        /// </summary>
        /// <param name="handler"></param>
        public void RemoveStateChangedHandler(IRealtimeSocket.StateEventHandler handler) =>
            _socketEventHandlers.Remove(handler);

        internal string? GetActiveTopicJoinRef(string topic) =>
            TryGetActiveOrPendingTopicJoinRef(topic, out var joinRef) ? joinRef : null;

        internal bool TryGetActiveOrPendingTopicJoinRef(string topic, out string? joinRef, Action<string>? onJoinRefCleared = null)
        {
            lock (_transportStateLock)
            {
                if (_activeTopicJoinRefs.TryGetValue(topic, out joinRef))
                {
                    RegisterTopicJoinRefClearedLocked(topic, joinRef, onJoinRefCleared);
                    return true;
                }

                if (_pendingTopicJoinRefs.TryGetValue(topic, out var pending)
                    && pending.Session.Active
                    && ReferenceEquals(pending.Session, _activeSession))
                {
                    joinRef = pending.JoinRef;
                    RegisterTopicJoinRefClearedLocked(topic, joinRef, onJoinRefCleared);
                    return true;
                }

                joinRef = null;
                return false;
            }
        }

        private void RegisterTopicJoinRefClearedLocked(string topic, string joinRef, Action<string>? callback)
        {
            if (callback == null)
                return;

            var key = (topic, joinRef);
            if (!_topicJoinRefClearedCallbacks.TryGetValue(key, out var list))
            {
                list = new List<Action<string>>();
                _topicJoinRefClearedCallbacks[key] = list;
            }
            list.Add(callback);
        }

        internal void UnregisterTopicJoinRefCleared(string topic, string joinRef, Action<string> callback)
        {
            List<System.Threading.Timer>? timersToDispose = null;
            lock (_transportStateLock)
            {
                var key = (topic, joinRef);
                if (_topicJoinRefClearedCallbacks.TryGetValue(key, out var list))
                {
                    list.Remove(callback);
                    if (list.Count == 0)
                    {
                        _topicJoinRefClearedCallbacks.Remove(key);
                        TryRetireExpiredOrphanedJoinRefLocked(topic, joinRef, ref timersToDispose);
                    }
                }
            }
            DisposeTimers(timersToDispose);
        }

        private void RemovePendingLeaveLocked(
            (string Topic, string LeaveRef) leaveKey,
            ref List<System.Threading.Timer>? timersToDispose)
        {
            _pendingLeaves.Remove(leaveKey);
            if (_pendingLeaveTimers.TryGetValue(leaveKey, out var pendingTimer))
            {
                _pendingLeaveTimers.Remove(leaveKey);
                timersToDispose ??= new List<System.Threading.Timer>();
                timersToDispose.Add(pendingTimer);
            }
        }

        private void RemovePendingLeavesForJoinRefLocked(
            string topic,
            string joinRef,
            ref List<System.Threading.Timer>? timersToDispose)
        {
            if (_pendingLeaves.Count == 0)
                return;

            List<(string Topic, string LeaveRef)>? staleLeaves = null;
            foreach (var entry in _pendingLeaves)
            {
                if (entry.Key.Topic == topic && entry.Value.JoinRef == joinRef)
                {
                    staleLeaves ??= new List<(string Topic, string LeaveRef)>();
                    staleLeaves.Add(entry.Key);
                }
            }

            if (staleLeaves == null)
                return;

            foreach (var leaveKey in staleLeaves)
                RemovePendingLeaveLocked(leaveKey, ref timersToDispose);
        }

        private void CollectAndClearLeaveStateLocked(ref List<System.Threading.Timer>? timersToDispose)
        {
            _pendingLeaves.Clear();
            _expiredOrphanedJoinRefs.Clear();
            if (_pendingLeaveTimers.Count > 0)
            {
                timersToDispose ??= new List<System.Threading.Timer>(_pendingLeaveTimers.Count + _leaveExpiryTimers.Count);
                timersToDispose.AddRange(_pendingLeaveTimers.Values);
                _pendingLeaveTimers.Clear();
            }

            if (_leaveExpiryTimers.Count > 0)
            {
                timersToDispose ??= new List<System.Threading.Timer>(_leaveExpiryTimers.Count);
                timersToDispose.AddRange(_leaveExpiryTimers.Values);
                _leaveExpiryTimers.Clear();
            }
        }

        private static void DisposeTimers(List<System.Threading.Timer>? timers)
        {
            if (timers == null)
                return;

            foreach (var timer in timers)
                timer.Dispose();
        }

        internal void RemovePendingLeave(string topic, string leaveRef)
        {
            List<System.Threading.Timer>? timersToDispose = null;
            lock (_transportStateLock)
            {
                var leaveKey = (topic, leaveRef);
                var hadPending = _pendingLeaves.TryGetValue(leaveKey, out var pending);
                RemovePendingLeaveLocked(leaveKey, ref timersToDispose);
                if (hadPending)
                    TryRetireExpiredOrphanedJoinRefLocked(topic, pending.JoinRef, ref timersToDispose);
            }
            DisposeTimers(timersToDispose);
        }

        private void InvokeJoinRefClearedWaiters(string joinRef, List<Action<string>>? waiters)
        {
            if (waiters == null)
                return;

            foreach (var waiter in waiters)
            {
                try { waiter(joinRef); }
                catch (Exception exception) { ReportHandlerFailure("join-cleared", exception); }
            }
        }

        internal void RecordActiveTopicJoinRef(string topic, string joinRef)
        {
            List<System.Threading.Timer>? timersToDispose = null;
            List<Action<string>>? supersededWaiters = null;
            string? supersededRef = null;
            lock (_transportStateLock)
            {
                if (_activeTopicJoinRefs.TryGetValue(topic, out var prevJoinRef) && prevJoinRef != joinRef)
                {
                    var prevKey = (topic, prevJoinRef);
                    _expiredOrphanedJoinRefs.Remove(prevKey);
                    RemovePendingLeavesForJoinRefLocked(topic, prevJoinRef, ref timersToDispose);
                    if (_leaveExpiryTimers.TryGetValue(prevKey, out var obsoleteTimer))
                    {
                        _leaveExpiryTimers.Remove(prevKey);
                        timersToDispose ??= new List<System.Threading.Timer>();
                        timersToDispose.Add(obsoleteTimer);
                    }
                    if (_topicJoinRefClearedCallbacks.TryGetValue(prevKey, out supersededWaiters))
                    {
                        _topicJoinRefClearedCallbacks.Remove(prevKey);
                        supersededRef = prevJoinRef;
                    }
                }
                _activeTopicJoinRefs[topic] = joinRef;
            }
            DisposeTimers(timersToDispose);
            if (supersededWaiters != null && supersededRef != null)
            {
                var capturedRef = supersededRef;
                var capturedWaiters = supersededWaiters;
                ThreadPool.QueueUserWorkItem(_ => InvokeJoinRefClearedWaiters(capturedRef, capturedWaiters));
            }
        }

        internal void ClearActiveTopicJoinRef(string topic, string joinRef, bool notifyWaitersSynchronously = false, TransportSession? expectedSession = null)
        {
            List<System.Threading.Timer>? timersToDispose = null;
            List<Action<string>>? clearedWaiters = null;
            lock (_transportStateLock)
            {
                if (expectedSession != null && (!expectedSession.Active || !ReferenceEquals(expectedSession, _activeSession)))
                    return;

                if (_activeTopicJoinRefs.TryGetValue(topic, out var current) && current == joinRef)
                    _activeTopicJoinRefs.Remove(topic);
                if (_pendingTopicJoinRefs.TryGetValue(topic, out var pending) && pending.JoinRef == joinRef)
                    _pendingTopicJoinRefs.Remove(topic);
                var key = (topic, joinRef);
                _expiredOrphanedJoinRefs.Remove(key);
                if (_topicJoinRefClearedCallbacks.TryGetValue(key, out clearedWaiters))
                    _topicJoinRefClearedCallbacks.Remove(key);

                RemovePendingLeavesForJoinRefLocked(topic, joinRef, ref timersToDispose);

                if (_leaveExpiryTimers.TryGetValue(key, out var timerToDispose))
                {
                    _leaveExpiryTimers.Remove(key);
                    timersToDispose ??= new List<System.Threading.Timer>();
                    timersToDispose.Add(timerToDispose);
                }
            }

            DisposeTimers(timersToDispose);
            if (clearedWaiters != null)
            {
                if (notifyWaitersSynchronously)
                    InvokeJoinRefClearedWaiters(joinRef, clearedWaiters);
                else
                    ThreadPool.QueueUserWorkItem(_ => InvokeJoinRefClearedWaiters(joinRef, clearedWaiters));
            }
        }

        private void TryHandlePendingLeaveAck(string topic, string leaveRef, TransportSession? expectedSession = null)
        {
            List<System.Threading.Timer>? timersToDispose = null;
            Action? deferredTestExpiry = null;
            Action<Action>? testScheduler = null;
            lock (_transportStateLock)
            {
                if (expectedSession != null && (!expectedSession.Active || !ReferenceEquals(expectedSession, _activeSession)))
                    return;

                var leaveKey = (topic, leaveRef);
                if (!_pendingLeaves.TryGetValue(leaveKey, out var pending))
                    return;

                RemovePendingLeaveLocked(leaveKey, ref timersToDispose);
                if (!pending.Session.Active || !ReferenceEquals(pending.Session, _activeSession))
                    goto Cleanup;

                if (!_activeTopicJoinRefs.TryGetValue(topic, out var currentJoinRef) || currentJoinRef != pending.JoinRef)
                    goto Cleanup;

                var timerKey = (topic, pending.JoinRef);
                if (_leaveExpiryTimers.TryGetValue(timerKey, out var replacedTimer))
                {
                    _leaveExpiryTimers.Remove(timerKey);
                    timersToDispose ??= new List<System.Threading.Timer>();
                    timersToDispose.Add(replacedTimer);
                }

                var session = pending.Session;
                var joinRef = pending.JoinRef;
                testScheduler = ScheduleLeaveAckExpiryForTest;
                if (testScheduler != null)
                {
                    deferredTestExpiry = () => ExpireAcknowledgedLeave(topic, joinRef, session, null);
                }
                else
                {
                    var graceMs = Math.Max(0, LeaveAckCloseGraceMs);
                    System.Threading.Timer? timer = null;
                    timer = new System.Threading.Timer(
                        _ => ExpireAcknowledgedLeave(topic, joinRef, session, timer),
                        null,
                        Timeout.Infinite,
                        Timeout.Infinite);
                    _leaveExpiryTimers[timerKey] = timer;
                    timer.Change(graceMs, Timeout.Infinite);
                }

            Cleanup: ;
            }

            DisposeTimers(timersToDispose);
            if (testScheduler != null && deferredTestExpiry != null)
                testScheduler(deferredTestExpiry);
        }

        private bool HasAnyPendingLeaveForJoinRefLocked(string topic, string joinRef)
        {
            foreach (var entry in _pendingLeaves)
            {
                if (entry.Key.Topic == topic && entry.Value.JoinRef == joinRef)
                    return true;
            }
            return false;
        }

        private void TryRetireExpiredOrphanedJoinRefLocked(
            string topic,
            string joinRef,
            ref List<System.Threading.Timer>? timersToDispose)
        {
            var key = (topic, joinRef);
            if (!_expiredOrphanedJoinRefs.Contains(key))
                return;

            if (!_activeTopicJoinRefs.TryGetValue(topic, out var currentJoinRef) || currentJoinRef != joinRef)
            {
                _expiredOrphanedJoinRefs.Remove(key);
                return;
            }

            if (_topicJoinRefClearedCallbacks.ContainsKey(key) || HasAnyPendingLeaveForJoinRefLocked(topic, joinRef))
                return;

            _expiredOrphanedJoinRefs.Remove(key);
            _activeTopicJoinRefs.Remove(topic);
            if (_leaveExpiryTimers.TryGetValue(key, out var obsoleteAckTimer))
            {
                _leaveExpiryTimers.Remove(key);
                timersToDispose ??= new List<System.Threading.Timer>();
                timersToDispose.Add(obsoleteAckTimer);
            }
        }

        private void ExpireUnansweredPendingLeave(
            string topic,
            string leaveRef,
            TransportSession session,
            string joinRef,
            System.Threading.Timer? timer)
        {
            List<System.Threading.Timer>? timersToDispose = null;
            if (timer != null)
                timersToDispose = new List<System.Threading.Timer> { timer };

            lock (_transportStateLock)
            {
                var leaveKey = (topic, leaveRef);
                if (timer != null
                    && _pendingLeaveTimers.TryGetValue(leaveKey, out var activeTimer)
                    && ReferenceEquals(activeTimer, timer))
                {
                    _pendingLeaveTimers.Remove(leaveKey);
                }

                if (_pendingLeaves.TryGetValue(leaveKey, out var pending)
                    && ReferenceEquals(pending.Session, session)
                    && pending.JoinRef == joinRef)
                {
                    RemovePendingLeaveLocked(leaveKey, ref timersToDispose);

                    // Mark the retiring ref as orphaned once its teardown leave expires, then retire
                    // _activeTopicJoinRefs[topic] immediately if unblocked or as soon as the final
                    // Postgres leave barrier waiter and pending leave are removed.
                    if (session.Active
                        && ReferenceEquals(session, _activeSession)
                        && _activeTopicJoinRefs.TryGetValue(topic, out var currentJoinRef)
                        && currentJoinRef == joinRef)
                    {
                        _expiredOrphanedJoinRefs.Add((topic, joinRef));
                        TryRetireExpiredOrphanedJoinRefLocked(topic, joinRef, ref timersToDispose);
                    }
                }
            }

            DisposeTimers(timersToDispose);
        }

        private void ExpireAcknowledgedLeave(string topic, string joinRef, TransportSession session, System.Threading.Timer? timer)
        {
            List<Action<string>>? clearedWaiters = null;
            lock (_transportStateLock)
            {
                var key = (topic, joinRef);
                if (timer != null && _leaveExpiryTimers.TryGetValue(key, out var active) && ReferenceEquals(active, timer))
                    _leaveExpiryTimers.Remove(key);

                if (session.Active
                    && ReferenceEquals(session, _activeSession)
                    && _activeTopicJoinRefs.TryGetValue(topic, out var currentJoinRef)
                    && currentJoinRef == joinRef)
                {
                    _activeTopicJoinRefs.Remove(topic);
                    if (_topicJoinRefClearedCallbacks.TryGetValue(key, out clearedWaiters))
                        _topicJoinRefClearedCallbacks.Remove(key);
                }
            }

            timer?.Dispose();
            InvokeJoinRefClearedWaiters(joinRef, clearedWaiters);
        }

        private void ResetDrainForSessionChange(TransportSession? retiredSession)
        {
            var shouldSchedule = false;
            lock (_drainStateLock)
            {
                _drainEpoch++;
                if (_drainWaitingForCallback)
                {
                    var isRetiredWait = _drainWaitingSession == null
                        || (retiredSession != null && ReferenceEquals(_drainWaitingSession, retiredSession))
                        || !_drainWaitingSession.Active
                        || !ReferenceEquals(_drainWaitingSession, Volatile.Read(ref _activeSession));
                    if (isRetiredWait)
                    {
                        _drainWaitingForCallback = false;
                        _drainWaitingSession = null;
                        if (!_sendQueue.IsEmpty)
                            shouldSchedule = true;
                        else
                            _sendDrainActive = 0;
                    }
                }
            }

            if (shouldSchedule)
                ThreadPool.QueueUserWorkItem(DrainSendQueueCallback, this);
        }

        internal bool IsReceiveSessionCurrent(TransportSession? receiveSession, long receiveGeneration)
        {
            if (receiveSession != null)
                return receiveSession.Active && ReferenceEquals(receiveSession, Volatile.Read(ref _activeSession));
            // Only direct synthetic notifications (receiveGeneration == 0) are allowed without a live
            // transport session; frames received through HandleSocketMessage require an active session.
            return receiveGeneration == 0;
        }

        internal void ActivateTransportConnection(WebSocket? socket = null)
        {
            var bound = socket ?? _connection.NativeClient ?? Volatile.Read(ref _factoryWebSocket);
            TransportSession? previous;
            List<System.Threading.Timer>? timersToDispose = null;
            lock (_reconnectGate)
            {
                lock (_transportStateLock)
                {
                    previous = _activeSession;
                    var nextGen = Interlocked.Increment(ref _connectionGeneration);
                    _activeSession = bound != null ? new TransportSession(nextGen, bound) : null;
                    if (previous != null)
                    {
                        _pendingHeartbeat = null;
                        _activeTopicJoinRefs.Clear();
                        _pendingTopicJoinRefs.Clear();
                        _topicJoinRefClearedCallbacks.Clear();
                        CollectAndClearLeaveStateLocked(ref timersToDispose);
                    }
                }
            }

            previous?.Invalidate();
            if (previous != null)
                ResetDrainForSessionChange(previous);
            DisposeTimers(timersToDispose);
        }

        internal bool TryInvalidateTransportConnection(TransportSession expectedSession) =>
            TryInvalidateTransportConnectionForReconnect(expectedSession, out _);

        private bool TryInvalidateTransportConnectionForReconnect(TransportSession expectedSession, out long invalidatedGeneration)
        {
            List<System.Threading.Timer>? timersToDispose = null;
            lock (_reconnectGate)
            {
                lock (_transportStateLock)
                {
                    if (!ReferenceEquals(_activeSession, expectedSession))
                    {
                        invalidatedGeneration = 0;
                        return false;
                    }

                    _activeSession = null;
                    invalidatedGeneration = Interlocked.Increment(ref _connectionGeneration);
                    _pendingHeartbeat = null;
                    _activeTopicJoinRefs.Clear();
                    _pendingTopicJoinRefs.Clear();
                    _topicJoinRefClearedCallbacks.Clear();
                    CollectAndClearLeaveStateLocked(ref timersToDispose);
                }
            }

            expectedSession.Invalidate();
            ResetDrainForSessionChange(expectedSession);
            DisposeTimers(timersToDispose);
            return true;
        }

        internal void InvalidateTransportConnection() =>
            InvalidateTransportConnectionReturningGeneration();

        private long InvalidateTransportConnectionReturningGeneration()
        {
            // Capture and clear _activeSession under _reconnectGate/_transportStateLock BEFORE
            // calling previous.Invalidate() so synchronous SendCts.Cancel() callbacks that activate
            // a replacement transport can never be wiped out by this retiring invalidation.
            TransportSession? previous;
            long invalidatedGeneration;
            List<System.Threading.Timer>? timersToDispose = null;
            lock (_reconnectGate)
            {
                lock (_transportStateLock)
                {
                    previous = _activeSession;
                    _activeSession = null;
                    invalidatedGeneration = Interlocked.Increment(ref _connectionGeneration);
                    _pendingHeartbeat = null;
                    _activeTopicJoinRefs.Clear();
                    _pendingTopicJoinRefs.Clear();
                    _topicJoinRefClearedCallbacks.Clear();
                    CollectAndClearLeaveStateLocked(ref timersToDispose);
                }
            }

            previous?.Invalidate();
            ResetDrainForSessionChange(previous);
            DisposeTimers(timersToDispose);
            return invalidatedGeneration;
        }

        private bool IsInvalidationCurrent(long invalidatedGeneration)
        {
            lock (_transportStateLock)
                return _activeSession == null && Interlocked.Read(ref _connectionGeneration) == invalidatedGeneration;
        }

        /// <summary>
        /// Notifies all listeners that the socket state has changed.
        /// </summary>
        /// <param name="newState"></param>
        private void NotifySocketStateChange(SocketState newState)
        {
            if (newState == SocketState.Close || newState == SocketState.Error)
                InvalidateTransportConnection();

            NotifySocketStateChangeInternal(newState, expectedInvalidatedGeneration: null);
        }

        private void NotifySocketStateChangeForInvalidation(SocketState newState, long expectedInvalidatedGeneration)
        {
            if (!IsInvalidationCurrent(expectedInvalidatedGeneration))
                return;

            NotifySocketStateChangeInternal(newState, expectedInvalidatedGeneration);
        }

        private void NotifySocketStateChangeInternal(SocketState newState, long? expectedInvalidatedGeneration)
        {
            if (_socketEventHandlers.Snapshot.Length == 0) return;

            if (Debugger.Instance.HasDebugHandlers)
                Debugger.Instance.Log(this, $"Socket State Change: {newState}");

            foreach (var handler in _socketEventHandlers.Snapshot)
            {
                if (expectedInvalidatedGeneration is { } expectedGen && !IsInvalidationCurrent(expectedGen))
                    return;

                try { handler.Invoke(this, newState); }
                catch (Exception exception) { ReportHandlerFailure("state", exception); }
            }
        }

        /// <summary>
        /// Clears all of the listeners from receiving event state changes.
        /// </summary>
        public void ClearStateChangedHandlers() =>
            _socketEventHandlers.Clear();

        /// <summary>
        /// Adds a listener to be notified when a message is received.
        /// </summary>
        /// <param name="handler"></param>
        public void AddMessageReceivedHandler(IRealtimeSocket.MessageEventHandler handler) =>
            _messageEventHandlers.Add(handler);

        /// <summary>
        /// Removes a specified listener from messages received.
        /// </summary>
        /// <param name="handler"></param>
        public void RemoveMessageReceivedHandler(IRealtimeSocket.MessageEventHandler handler) =>
            _messageEventHandlers.Remove(handler);

        /// <summary>
        /// Notifies all listeners that the socket has received a message
        /// </summary>
        /// <param name="heartbeat"></param>
        private void NotifyMessageReceived(SocketResponse heartbeat)
        {
            if (!IsReceiveSessionCurrent(heartbeat.ReceiveSession, heartbeat.ReceiveGeneration))
                return;

            if ((heartbeat._event == ChannelEventClose || heartbeat._event == ChannelEventError)
                && heartbeat.Topic != null
                && heartbeat.Ref != null)
            {
                ClearActiveTopicJoinRef(heartbeat.Topic, heartbeat.Ref, notifyWaitersSynchronously: true, expectedSession: heartbeat.ReceiveSession);
            }
            else if (heartbeat._event == ChannelEventReply
                && heartbeat.Topic != null
                && heartbeat.Ref != null)
            {
                if (heartbeat.Payload?.Status == PhoenixStatusError)
                    ClearActiveTopicJoinRef(heartbeat.Topic, heartbeat.Ref, notifyWaitersSynchronously: true, expectedSession: heartbeat.ReceiveSession);
                TryHandlePendingLeaveAck(heartbeat.Topic, heartbeat.Ref, expectedSession: heartbeat.ReceiveSession);
            }

            foreach (var handler in _messageEventHandlers.Snapshot)
            {
                if (!IsReceiveSessionCurrent(heartbeat.ReceiveSession, heartbeat.ReceiveGeneration))
                    return;
                try { handler.Invoke(this, heartbeat); }
                catch (Exception exception) { ReportHandlerFailure("message", exception); }
            }
        }

        /// <summary>
        /// Clears all of the listeners from receiving event state changes.
        /// </summary>
        public void ClearMessageReceivedHandlers() =>
            _messageEventHandlers.Clear();

        /// <summary>
        /// Adds a listener to be notified when a message is received.
        /// </summary>
        /// <param name="handler"></param>
        public void AddHeartbeatHandler(IRealtimeSocket.HeartbeatEventHandler handler) =>
            _heartbeatEventHandlers.Add(handler);

        /// <summary>
        /// Removes a specified listener from messages received.
        /// </summary>
        /// <param name="handler"></param>
        public void RemoveHeartbeatHandler(IRealtimeSocket.HeartbeatEventHandler handler) =>
            _heartbeatEventHandlers.Remove(handler);

        /// <summary>
        /// Notifies all listeners that the socket has received a heartbeat
        /// </summary>
        /// <param name="heartbeat"></param>
        private void NotifyHeartbeatReceived(SocketResponse heartbeat)
        {
            foreach (var handler in _heartbeatEventHandlers.Snapshot)
            {
                try { handler.Invoke(this, heartbeat); }
                catch (Exception exception) { ReportHandlerFailure("heartbeat", exception); }
            }
        }

        private void ReportHandlerFailure(string kind, Exception exception)
        {
            // Application callbacks run on the transport receive path. One failed
            // consumer (or diagnostic logger) must not disconnect every channel.
            try { Debugger.Instance.Log(this, $"Socket callback failed: {kind}", exception); }
            catch { /* A diagnostic consumer must not terminate reception either. */ }
        }

        /// <summary>
        /// Clears all of the listeners from receiving event state changes.
        /// </summary>
        public void ClearHeartbeatHandlers() =>
            _heartbeatEventHandlers.Clear();

        /// <summary>
        /// Adds an error event handler.
        /// </summary>
        /// <param name="handler"></param>
        public void AddErrorHandler(IRealtimeSocket.ErrorEventHandler handler) =>
            _errorEventHandlers.Add(handler);

        /// <summary>
        /// Removes an error event handler
        /// </summary>
        /// <param name="handler"></param>
        /// <exception cref="NotImplementedException"></exception>
        public void RemoveErrorHandler(IRealtimeSocket.ErrorEventHandler handler) =>
            _errorEventHandlers.Remove(handler);

        /// <summary>
        /// Clears Error Event Handlers
        /// </summary>
        public void ClearErrorHandlers() =>
            _errorEventHandlers.Clear();

        private void NotifyErrorOccurred(RealtimeException exception)
        {
            NotifySocketStateChange(SocketState.Error);

            foreach (var handler in _errorEventHandlers.Snapshot)
                handler.Invoke(this, exception);
        }

        #endregion

        /// <summary>
        /// Pushes formatted data to the socket server.
        ///
        /// If the connection is not alive, the data will be placed into a buffer to be sent when reconnected.
        /// Subclasses supplying a genuinely custom transport (not using <see cref="RealtimeSocket"/>'s
        /// built-in WebSocket queue) must also override <see cref="PushLive"/> and <see cref="PushLivePair"/>.
        /// </summary>
        /// <param name="data"></param>
        public virtual void Push(SocketRequest data) => EnqueueOrBuffer(data, allowBuffer: true);

        /// <summary>
        /// Sends a live-only (non-buffered) request on the active transport. Defaults to
        /// <see cref="RealtimeSocket"/>'s session-bound async send queue so subclasses that inherit
        /// or wrap <see cref="Push"/> keep live-only session binding, while genuinely custom
        /// transports override this operation explicitly.
        /// </summary>
        /// <param name="data"></param>
        public virtual bool PushLive(SocketRequest data) =>
            EnqueueOrBuffer(data, allowBuffer: false, expectedSession: data.ExpectedSession);

        /// <summary>
        /// Atomically sends an optional final frame (such as a room departure broadcast) immediately
        /// ahead of a trailing teardown frame (such as <c>phx_leave</c>) on the same live transport.
        /// Defaults to <see cref="RealtimeSocket"/>'s atomic session-bound paired enqueue so subclasses
        /// that inherit or wrap <see cref="Push"/> never split teardown across connections, while
        /// genuinely custom transports override this operation explicitly.
        /// </summary>
        /// <param name="first"></param>
        /// <param name="second"></param>
        public virtual bool PushLivePair(SocketRequest? first, SocketRequest second) =>
            TryPushLivePair(second.ExpectedSession ?? first?.ExpectedSession, first, second);

        /// <summary>
        /// Evaluates any internal send guard attached to <paramref name="data"/> so subclasses
        /// overriding <see cref="PushLive"/> or <see cref="PushLivePair"/> can honor cancellation
        /// and attempt-scoping checks.
        /// </summary>
        /// <param name="data"></param>
        protected static bool ShouldSendRequest(SocketRequest? data) =>
            data?.ShouldSend == null || data.ShouldSend();

        /// <summary>
        /// Enqueues a fire-and-forget request onto the live send queue without falling back to the
        /// offline reconnect buffer. The liveness check runs under <see cref="_bufferLock"/> so a
        /// concurrent disconnect cannot buffer a stale broadcast ahead of the next join.
        /// </summary>
        internal bool TryPushLive(SocketRequest data) => PushLive(data);

        /// <summary>
        /// Atomically enqueues an optional final frame (such as a room departure broadcast) immediately
        /// ahead of a trailing frame (such as <c>phx_leave</c>) on the same live <see cref="TransportSession"/>.
        /// Both frames share one session check under <see cref="_bufferLock"/> so teardown never drops a
        /// queued departure broadcast when the send worker is stalled, and neither frame can cross a reconnect.
        /// </summary>
        internal bool TryPushLivePair(TransportSession? expectedSession, SocketRequest? first, SocketRequest second)
        {
            if (first != null)
                first.HandledByRealtimeSocketQueue = true;
            second.HandledByRealtimeSocketQueue = true;

            if ((first?.ShouldSend != null && !first.ShouldSend())
                || (second.ShouldSend != null && !second.ShouldSend()))
                return false;

            var entrySession = expectedSession ?? Volatile.Read(ref _activeSession);
            if (entrySession == null)
                return false;

            lock (_bufferLock)
            {
                var currentSession = Volatile.Read(ref _activeSession);
                if (!ReferenceEquals(currentSession, entrySession))
                    return false;

                if (!currentSession.Active || currentSession.Socket.State != WebSocketState.Open)
                    return false;

                if ((first?.ShouldSend != null && !first.ShouldSend())
                    || (second.ShouldSend != null && !second.ShouldSend()))
                    return false;

                if (_buffer.Count > 0)
                {
                    for (var i = 0; i < _buffer.Count; i++)
                    {
                        var buffered = _buffer[i];
                        if (buffered.ShouldSend == null || buffered.ShouldSend())
                            _sendQueue.Enqueue(new QueuedSend(buffered, currentSession));
                    }
                    _buffer.Clear();
                }

                if (first != null)
                    _sendQueue.Enqueue(new QueuedSend(first, currentSession));
                _sendQueue.Enqueue(new QueuedSend(second, currentSession));
            }

            TryScheduleSendDrain();
            return true;
        }

        internal void EnqueueForDrain(SocketRequest request) =>
            _sendQueue.Enqueue(new QueuedSend(request, null));

        /// <summary>
        /// Immediately removes a cancelled or superseded request (and any other invalidated entries)
        /// from the offline reconnect buffer so removed channels are not retained during an outage.
        /// </summary>
        internal void RemoveBufferedRequest(SocketRequest? request)
        {
            if (request == null)
                return;

            lock (_bufferLock)
            {
                for (var i = _buffer.Count - 1; i >= 0; i--)
                {
                    var buffered = _buffer[i];
                    if (ReferenceEquals(buffered, request)
                        || (buffered.ShouldSend != null && !buffered.ShouldSend()))
                        _buffer.RemoveAt(i);
                }
            }
        }

        private bool EnqueueOrBuffer(SocketRequest data, bool allowBuffer, TransportSession? expectedSession = null)
        {
            data.HandledByRealtimeSocketQueue = true;
            if (data.ShouldSend != null && !data.ShouldSend())
                return false;

            // Capture the active transport session snapshot once before taking _bufferLock so a
            // reconnect while entering the lock cannot silently re-bind a dead connection's frame
            // onto the replacement WebSocket.
            var entrySession = expectedSession ?? Volatile.Read(ref _activeSession);
            lock (_bufferLock)
            {
                var currentSession = Volatile.Read(ref _activeSession);
                if (entrySession != null && !ReferenceEquals(currentSession, entrySession))
                    return false;

                if (currentSession == null || !currentSession.Active || currentSession.Socket.State != WebSocketState.Open)
                {
                    if (allowBuffer && entrySession == null && (data.ShouldSend == null || data.ShouldSend()))
                        _buffer.Add(data);
                    return false;
                }

                if (data.ShouldSend != null && !data.ShouldSend())
                    return false;

                if (_buffer.Count > 0)
                {
                    for (var i = 0; i < _buffer.Count; i++)
                    {
                        var buffered = _buffer[i];
                        if (buffered.ShouldSend == null || buffered.ShouldSend())
                            _sendQueue.Enqueue(new QueuedSend(buffered, currentSession));
                    }
                    _buffer.Clear();
                }

                _sendQueue.Enqueue(new QueuedSend(data, currentSession));
            }

            TryScheduleSendDrain();
            return true;
        }

        private void TryScheduleSendDrain()
        {
            lock (_drainStateLock)
            {
                if (_sendDrainActive != 0)
                    return;
                _sendDrainActive = 1;
            }
            ThreadPool.QueueUserWorkItem(DrainSendQueueCallback, this);
        }

        private bool SendBoundFrame(WebSocket socket, string encoded, CancellationToken cancellationToken)
        {
            if (socket.State != WebSocketState.Open || cancellationToken.IsCancellationRequested)
                return false;

            try
            {
                var requiredBytes = Encoding.UTF8.GetMaxByteCount(encoded.Length);
                if (requiredBytes > _sendByteBuffer.Length)
                    requiredBytes = Encoding.UTF8.GetByteCount(encoded);

                byte[] buffer;
                if (requiredBytes <= _sendByteBuffer.Length)
                {
                    buffer = _sendByteBuffer;
                }
                else if (requiredBytes <= MaxRetainedSendByteBufferLength)
                {
                    var nextSize = _sendByteBuffer.Length;
                    while (nextSize < requiredBytes && nextSize < MaxRetainedSendByteBufferLength)
                        nextSize = Math.Min(MaxRetainedSendByteBufferLength, nextSize * 2);
                    _sendByteBuffer = new byte[nextSize];
                    buffer = _sendByteBuffer;
                }
                else
                {
                    buffer = new byte[requiredBytes];
                }

                var count = Encoding.UTF8.GetBytes(encoded, 0, encoded.Length, buffer, 0);
                // Write directly to the exact WebSocket instance bound to this TransportSession
                // rather than Websocket.Client's shared send queue, so a frame can never cross a
                // reconnect onto a replacement WebSocket.
                socket.SendAsync(new ArraySegment<byte>(buffer, 0, count), WebSocketMessageType.Text, true, cancellationToken)
                    .GetAwaiter()
                    .GetResult();
                return true;
            }
            catch (OperationCanceledException)
            {
                return false;
            }
            catch (WebSocketException)
            {
                return false;
            }
            catch (ObjectDisposedException)
            {
                return false;
            }
            catch (InvalidOperationException)
            {
                return false;
            }
        }

        private void SendEncodedFrame(SocketRequest request, TransportSession? boundSession, string encoded)
        {
            var isJoin = request.Event == ChannelEventJoin && request.Topic != null && request.Ref != null;
            var isLeave = request.Event == ChannelEventLeave
                && request.Topic != null
                && request.Ref != null
                && !string.IsNullOrEmpty(request.JoinRef);
            var sent = false;
            var notifyTransmittedOutsideLocks = false;
            List<Action<string>>? abortWaiters = null;
            List<Action<string>>? supersededWaiters = null;
            string? supersededRef = null;
            List<System.Threading.Timer>? timersToDispose = null;
            Action? deferredPendingLeaveExpiry = null;
            Action<Action>? pendingLeaveTestScheduler = null;

            lock (_socketWriteLock)
            {
                TransportSession? targetSession;
                var reserved = false;
                var leaveReserved = false;
                lock (_transportStateLock)
                {
                    targetSession = boundSession ?? _activeSession;
                    if (targetSession == null || !targetSession.Active || !ReferenceEquals(targetSession, _activeSession))
                        return;

                    if (request.ShouldSend != null && !request.ShouldSend())
                        return;

                    if (request.TryBeginSend != null && !request.TryBeginSend())
                        return;

                    if (isJoin)
                    {
                        _pendingTopicJoinRefs[request.Topic!] = (targetSession, request.Ref!);
                        reserved = true;
                    }
                    else if (isLeave
                        && _activeTopicJoinRefs.TryGetValue(request.Topic!, out var activeJoinRef)
                        && activeJoinRef == request.JoinRef)
                    {
                        _pendingLeaves[(request.Topic!, request.Ref!)] = (targetSession, request.JoinRef!);
                        leaveReserved = true;
                    }

                    request.OnSendStartingSession?.Invoke(targetSession);
                }

                // Perform network I/O outside _transportStateLock so a stalled write
                // never freezes main-thread channel/rejoin bookkeeping, while keeping
                // direct WebSocket writes serialized on _socketWriteLock. The final
                // guard ran before reservation above, so we proceed straight to write.
                try
                {
                    sent = SendBoundFrame(targetSession.Socket, encoded, targetSession.SendCts.Token);
                }
                finally
                {
                    lock (_transportStateLock)
                    {
                        var reservationStillPresent = false;
                        if (reserved
                            && _pendingTopicJoinRefs.TryGetValue(request.Topic!, out var pending)
                            && ReferenceEquals(pending.Session, targetSession)
                            && pending.JoinRef == request.Ref)
                        {
                            _pendingTopicJoinRefs.Remove(request.Topic!);
                            reservationStillPresent = true;
                        }

                        if (leaveReserved)
                        {
                            var leaveKey = (request.Topic!, request.Ref!);
                            if (!sent || !targetSession.Active || !ReferenceEquals(targetSession, _activeSession))
                            {
                                if (_pendingLeaves.TryGetValue(leaveKey, out var stalePending)
                                    && ReferenceEquals(stalePending.Session, targetSession))
                                {
                                    RemovePendingLeaveLocked(leaveKey, ref timersToDispose);
                                }
                            }
                            else if (_pendingLeaves.TryGetValue(leaveKey, out var livePending)
                                && ReferenceEquals(livePending.Session, targetSession)
                                && livePending.JoinRef == request.JoinRef)
                            {
                                var leaveTopic = request.Topic!;
                                var leaveRef = request.Ref!;
                                var leaveJoinRef = request.JoinRef!;
                                var leaveSession = targetSession;
                                pendingLeaveTestScheduler = SchedulePendingLeaveExpiryForTest;
                                if (pendingLeaveTestScheduler != null)
                                {
                                    deferredPendingLeaveExpiry = () =>
                                        ExpireUnansweredPendingLeave(leaveTopic, leaveRef, leaveSession, leaveJoinRef, null);
                                }
                                else
                                {
                                    var timeoutMs = Math.Max(1, PendingLeaveTimeoutMs);
                                    System.Threading.Timer? leaveTimer = null;
                                    leaveTimer = new System.Threading.Timer(
                                        _ => ExpireUnansweredPendingLeave(leaveTopic, leaveRef, leaveSession, leaveJoinRef, leaveTimer),
                                        null,
                                        Timeout.Infinite,
                                        Timeout.Infinite);
                                    if (_pendingLeaveTimers.TryGetValue(leaveKey, out var replacedPendingTimer))
                                    {
                                        timersToDispose ??= new List<System.Threading.Timer>();
                                        timersToDispose.Add(replacedPendingTimer);
                                    }
                                    _pendingLeaveTimers[leaveKey] = leaveTimer;
                                    leaveTimer.Change(timeoutMs, Timeout.Infinite);
                                }
                            }
                        }

                        if (sent
                            && targetSession.Active
                            && ReferenceEquals(targetSession, _activeSession)
                            && (!isJoin || reservationStillPresent))
                        {
                            if (isJoin)
                            {
                                if (_activeTopicJoinRefs.TryGetValue(request.Topic!, out var prevJoinRef)
                                    && prevJoinRef != request.Ref)
                                {
                                    var prevKey = (request.Topic!, prevJoinRef);
                                    _expiredOrphanedJoinRefs.Remove(prevKey);
                                    RemovePendingLeavesForJoinRefLocked(request.Topic!, prevJoinRef, ref timersToDispose);
                                    if (_leaveExpiryTimers.TryGetValue(prevKey, out var obsoleteLeaveTimer))
                                    {
                                        _leaveExpiryTimers.Remove(prevKey);
                                        timersToDispose ??= new List<System.Threading.Timer>();
                                        timersToDispose.Add(obsoleteLeaveTimer);
                                    }
                                    if (_topicJoinRefClearedCallbacks.TryGetValue(prevKey, out supersededWaiters))
                                    {
                                        _topicJoinRefClearedCallbacks.Remove(prevKey);
                                        supersededRef = prevJoinRef;
                                    }
                                }
                                _activeTopicJoinRefs[request.Topic!] = request.Ref!;
                            }
                            request.OnTransmittedSession?.Invoke(targetSession);
                            request.OnTransmitted?.Invoke();
                            notifyTransmittedOutsideLocks = true;
                        }
                        else
                        {
                            request.OnSendFailed?.Invoke();
                            if (isJoin && reservationStillPresent)
                            {
                                var key = (request.Topic!, request.Ref!);
                                if (_topicJoinRefClearedCallbacks.TryGetValue(key, out abortWaiters))
                                    _topicJoinRefClearedCallbacks.Remove(key);
                            }
                        }
                    }
                }
            }

            DisposeTimers(timersToDispose);
            if (pendingLeaveTestScheduler != null && deferredPendingLeaveExpiry != null)
                pendingLeaveTestScheduler(deferredPendingLeaveExpiry);
            if (notifyTransmittedOutsideLocks)
            {
                try { request.OnTransmittedOutsideLocks?.Invoke(); }
                catch (Exception exception) { ReportHandlerFailure("transmitted", exception); }
            }
            if (supersededWaiters != null && supersededRef != null)
                InvokeJoinRefClearedWaiters(supersededRef, supersededWaiters);
            if (abortWaiters != null)
                InvokeJoinRefClearedWaiters(request.Ref!, abortWaiters);

            if (sent
                && _options.LogRawSocketMessages
                && Debugger.Instance.HasDebugHandlers
                && (_options.LogBroadcastSocketMessages || request.Event != ChannelEventBroadcast))
            {
                // Never log raw encoded bodies for phx_join or access_token frames, because
                // private join encoders (e.g., RoomJoinEncoder) and auth pushes embed JWTs.
                var isSensitive = request.Event == ChannelEventJoin || request.Event == ChannelAccessToken;
                var logMessage = isSensitive
                    ? $"Socket Push [topic: {request.Topic}, event: {request.Event}, ref: {request.Ref}]"
                    : $"Socket Push [topic: {request.Topic}, event: {request.Event}, ref: {request.Ref}]:\n\t{encoded}";
                Debugger.Instance.Log(this, logMessage);
            }
        }

        private void DrainSendQueue()
        {
            lock (_drainStateLock)
                _sendDrainActive = 1;

            try
            {
                while (true)
                {
                    while (_sendQueue.TryDequeue(out var entry))
                    {
                        var request = entry.Request;
                        var boundSession = entry.Session;
                        if (boundSession != null && (!boundSession.Active || !ReferenceEquals(boundSession, Volatile.Read(ref _activeSession))))
                            continue;

                        if (request.ShouldSend != null && !request.ShouldSend())
                            continue;

                        if (request.ResolveJoinRef != null)
                        {
                            var missingJoinRef = false;
                            var sessionInvalid = false;
                            lock (_transportStateLock)
                            {
                                if (boundSession != null && (!boundSession.Active || !ReferenceEquals(boundSession, _activeSession)))
                                {
                                    sessionInvalid = true;
                                }
                                else
                                {
                                    request.JoinRef = request.ResolveJoinRef();
                                    missingJoinRef = string.IsNullOrEmpty(request.JoinRef);
                                }
                            }

                            if (sessionInvalid)
                                continue;

                            if (missingJoinRef)
                            {
                                try { request.OnJoinRefMissing?.Invoke(); }
                                catch (Exception exception) { ReportHandlerFailure("join-ref-missing", exception); }
                                continue;
                            }
                        }

                        // Wait for each encode callback to complete before advancing the FIFO so a
                        // deferred encoder cannot let a trailing frame (such as phx_leave) overtake
                        // an earlier frame (such as room.presence.bye) on the same session.
                        // Decide whether to pause using the dequeued frame's own boundSession so a
                        // reconnect during a prior inline send cannot make a replacement-session frame
                        // skip waiting on its deferred encoder.
                        // callbackState: 0 = encoding, 1 = callback finished inline, 2 = Encode returned, 3 = deferred finished early.
                        var callbackState = 0;
                        var callbackInvoked = 0;
                        var itemEpoch = boundSession == null ? Interlocked.Read(ref _drainEpoch) : 0L;
                        Action? onSkipped = null;

                        void CompleteDrainStep()
                        {
                            if (onSkipped != null)
                                request.EndEncode(onSkipped);

                            if (Interlocked.CompareExchange(ref callbackState, 1, 0) == 2)
                            {
                                var shouldSchedule = false;
                                lock (_drainStateLock)
                                {
                                    var matchesWait = _drainWaitingForCallback
                                        && (boundSession != null
                                            ? ReferenceEquals(_drainWaitingSession, boundSession)
                                            : _drainWaitingEpoch == itemEpoch && _drainEpoch == itemEpoch);
                                    if (matchesWait)
                                    {
                                        _drainWaitingForCallback = false;
                                        _drainWaitingSession = null;
                                        shouldSchedule = true;
                                    }
                                    else if (!_drainWaitingForCallback)
                                    {
                                        var stillCurrent = boundSession != null
                                            ? (boundSession.Active && ReferenceEquals(boundSession, Volatile.Read(ref _activeSession)))
                                            : _drainEpoch == itemEpoch;
                                        if (stillCurrent)
                                            Volatile.Write(ref callbackState, 3);
                                    }
                                }

                                if (shouldSchedule)
                                    ThreadPool.QueueUserWorkItem(DrainSendQueueCallback, this);
                            }
                        }

                        onSkipped = () =>
                        {
                            if (Interlocked.Exchange(ref callbackInvoked, 1) != 0)
                                return;
                            CompleteDrainStep();
                        };
                        request.BeginEncode(onSkipped);
                        try
                        {
                            _options.Encode!(request, encoded =>
                            {
                                if (Interlocked.Exchange(ref callbackInvoked, 1) != 0)
                                    return;

                                try
                                {
                                    if (!string.IsNullOrEmpty(encoded))
                                        SendEncodedFrame(request, boundSession, encoded);
                                }
                                catch (Exception exception)
                                {
                                    ReportHandlerFailure("push", exception);
                                }
                                finally
                                {
                                    CompleteDrainStep();
                                }
                            });
                        }
                        catch (Exception exception)
                        {
                            request.EndEncode(onSkipped);
                            ReportHandlerFailure("push", exception);
                            if (Interlocked.Exchange(ref callbackInvoked, 1) == 0)
                                Interlocked.CompareExchange(ref callbackState, 1, 0);
                            continue;
                        }

                        if (Interlocked.CompareExchange(ref callbackState, 2, 0) == 0)
                        {
                            lock (_drainStateLock)
                            {
                                if (Volatile.Read(ref callbackState) == 3)
                                    continue;

                                var stillCurrent = boundSession != null
                                    ? (boundSession.Active && ReferenceEquals(boundSession, Volatile.Read(ref _activeSession)))
                                    : _drainEpoch == itemEpoch;
                                if (!stillCurrent)
                                    continue;

                                _drainWaitingForCallback = true;
                                _drainWaitingSession = boundSession;
                                _drainWaitingEpoch = itemEpoch;
                                return;
                            }
                        }
                    }

                    lock (_drainStateLock)
                    {
                        if (_sendQueue.IsEmpty)
                        {
                            _sendDrainActive = 0;
                            return;
                        }
                    }
                }
            }
            catch (Exception exception)
            {
                lock (_drainStateLock)
                {
                    _drainWaitingForCallback = false;
                    _drainWaitingSession = null;
                    _sendDrainActive = 0;
                }
                ReportHandlerFailure("push", exception);
            }
        }

        /// <summary>
        /// Returns the latency (in millis) of roundtrip time from socket to server and back.
        /// </summary>
        /// <returns></returns>
        public Task<double> GetLatency()
        {
            var tsc = new TaskCompletionSource<double>();
            var start = DateTime.Now;
            var pingRef = Guid.NewGuid().ToString();

            // ReSharper disable once ConvertToLocalFunction
            IRealtimeSocket.MessageEventHandler? messageHandler = null;
            messageHandler = (_, messageResponse) =>
            {
                if (messageResponse.Ref != pingRef) return;

                RemoveMessageReceivedHandler(messageHandler!);
                tsc.SetResult((DateTime.Now - start).TotalMilliseconds);
            };
            AddMessageReceivedHandler(messageHandler);

            Push(new SocketRequest { Topic = "phoenix", Event = "heartbeat", Ref = pingRef });

            return tsc.Task;
        }

        /// <summary>
        /// Maintains a heartbeat connection with the socket server to prevent disconnection.
        /// </summary>
        private void SendHeartbeat() => SendHeartbeat(null);

        private void SendHeartbeat(TransportSession? expectedSession)
        {
            var heartbeatSession = expectedSession ?? Volatile.Read(ref _activeSession);
            if (heartbeatSession == null || !heartbeatSession.Active)
                return;

            bool timedOut;
            string? nextRef = null;
            lock (_transportStateLock)
            {
                if (!heartbeatSession.Active || !ReferenceEquals(heartbeatSession, _activeSession))
                    return;

                if (_pendingHeartbeat is { } pending
                    && pending.Session.Active
                    && ReferenceEquals(pending.Session, heartbeatSession))
                {
                    timedOut = true;
                    _pendingHeartbeat = null;
                }
                else
                {
                    timedOut = false;
                    nextRef = MakeMsgRef();
                    _pendingHeartbeat = (heartbeatSession, nextRef);
                }
            }

            if (timedOut)
            {
                if (!TryInvalidateTransportConnectionForReconnect(heartbeatSession, out var invalidatedGeneration))
                    return;

                Debugger.Instance.Log(this, "Socket Heartbeat Timeout: Attempting to re-establish a connection.");
                TryReconnectAfterTimeout(heartbeatSession, invalidatedGeneration);
                return;
            }

            var heartbeatRef = nextRef!;
            var queued = TryPushLive(new SocketRequest
            {
                Topic = "phoenix",
                Event = "heartbeat",
                Ref = heartbeatRef,
                Payload = new Dictionary<string, string>(),
                ShouldSend = () => heartbeatSession.Active && ReferenceEquals(heartbeatSession, Volatile.Read(ref _activeSession)),
            });
            if (!queued)
            {
                lock (_transportStateLock)
                {
                    if (_pendingHeartbeat is { } current
                        && ReferenceEquals(current.Session, heartbeatSession)
                        && current.Ref == heartbeatRef)
                        _pendingHeartbeat = null;
                }
            }
        }

        private void TryReconnectAfterTimeout(TransportSession timedOutSession, long invalidatedGeneration)
        {
            // Websocket.Client treats Stop() as a user-initiated close and permanently
            // disables its automatic reconnection, so a single missed heartbeat reply
            // left the socket dead until the client was recreated. Serialize reconnect
            // initiation with session activation/invalidation so an overdue timeout that
            // paused in a debug callback cannot tear down a healthy replacement socket.
            lock (_reconnectGate)
            {
                lock (_transportStateLock)
                {
                    if (_activeSession != null || Interlocked.Read(ref _connectionGeneration) != invalidatedGeneration)
                        return;

                    var nativeClient = _connection.NativeClient;
                    var factoryClient = Volatile.Read(ref _factoryWebSocket);
                    if ((nativeClient != null && !ReferenceEquals(nativeClient, timedOutSession.Socket))
                        || (factoryClient != null && !ReferenceEquals(factoryClient, timedOutSession.Socket)))
                        return;

                    _isReconnecting = true;
                }

                if (ReconnectTransportForTest != null)
                {
                    ReconnectTransportForTest();
                    return;
                }

                if (_connection.IsRunning)
                    _ = _connection.Reconnect();
            }
        }

        /// <summary>
        /// Called when the socket opens, registers the heartbeat thread and cancels the reconnection timer.
        /// </summary>
        private void HandleSocketOpened()
        {
            _reconnectionAttempts = 0;
            _hasSuccessfullyConnectedOnce = true;

            // Bind the new native WebSocket and advance the connection generation before
            // notifying Reconnect or flushing the buffer so replacement joins target it.
            ActivateTransportConnection();

            // Was a reconnection attempt
            if (_isReconnecting)
                NotifySocketStateChange(SocketState.Reconnect);

            // Reset flag for reconnections
            _isReconnecting = false;

            if (Debugger.Instance.HasDebugHandlers)
                Debugger.Instance.Log(this, $"Socket Connected to: {SafeEndpointForLog}");

            lock (_transportStateLock)
                _pendingHeartbeat = null;
            var loopSession = Volatile.Read(ref _activeSession);
            var loopCts = new CancellationTokenSource();
            var previousCts = Interlocked.Exchange(ref _heartbeatTokenSource, loopCts);
            previousCts?.Cancel();
            if (loopSession != null)
                Task.Run(() => EmitHeartbeat(loopSession, loopCts.Token), loopCts.Token);

            // Send any pending `Push` messages that were queued while socket was disconnected.
            FlushBuffer();

            NotifySocketStateChange(SocketState.Open);
        }

        private async Task EmitHeartbeat(TransportSession session, CancellationToken token)
        {
            while (!token.IsCancellationRequested
                && session.Active
                && ReferenceEquals(session, Volatile.Read(ref _activeSession)))
            {
                SendHeartbeat(session);
                await Task.Delay(_options.HeartbeatInterval, token);
            }
        }

        #region Socket Event Handlers

        /// <summary>
        /// The socket has reconnected (or connected)
        /// </summary>
        /// <param name="reconnectionInfo"></param>
        private void HandleSocketReconnectionHappened(ReconnectionInfo reconnectionInfo)
        {
            if (Debugger.Instance.HasDebugHandlers)
                Debugger.Instance.Log(this, $"Socket Reconnection: {reconnectionInfo.Type}");

            if (reconnectionInfo.Type != ReconnectionType.Initial)
                _isReconnecting = true;

            HandleSocketOpened();
        }

        /// <summary>
        /// The socket has disconnected, called either through a socket closing or erroring.
        /// </summary>
        /// <param name="disconnectionInfo"></param>
        private void HandleSocketDisconnectionHappened(DisconnectionInfo disconnectionInfo)
        {
            var invalidatedGeneration = InvalidateTransportConnectionReturningGeneration();

            if (Debugger.Instance.HasDebugHandlers)
                Debugger.Instance.Log(this, $"Socket Disconnection: {disconnectionInfo.Type}", disconnectionInfo.Exception);

            // If a replacement transport activated during debug callbacks, suppress stale disconnect handling.
            if (!IsInvalidationCurrent(invalidatedGeneration))
                return;

            if (disconnectionInfo.Exception != null)
                HandleSocketErrorForInvalidation(disconnectionInfo, invalidatedGeneration);
            else
                HandleSocketClosedForInvalidation(disconnectionInfo, invalidatedGeneration);
        }

        /// <summary>
        /// Parses a received socket message into a non-generic type while preserving strict FIFO
        /// receive order per transport session across synchronous and deferred decoders.
        /// </summary>
        /// <param name="args"></param>
        private void HandleSocketMessage(ResponseMessage args)
        {
            if (args.Text is not { } rawText)
                return;
            var receiveSession = Volatile.Read(ref _activeSession);
            if (receiveSession == null || !receiveSession.Active)
                return;
            var receiveGeneration = receiveSession.Generation;
            if (!receiveSession.TryAllocateReceiveSequence(out var receiveSequence))
                return;

            var callbackGuard = 0;
            try
            {
                _options.Decode!(rawText, decoded =>
                {
                    if (Interlocked.Exchange(ref callbackGuard, 1) != 0)
                        return;
                    CompleteDecodedReceive(receiveSession, receiveGeneration, receiveSequence, rawText, decoded);
                });
            }
            catch (Exception ex)
            {
                ReportHandlerFailure("decode", ex);
                if (Interlocked.Exchange(ref callbackGuard, 1) == 0)
                    CompleteDecodedReceive(receiveSession, receiveGeneration, receiveSequence, rawText, null);
            }
        }

        private void CompleteDecodedReceive(
            TransportSession receiveSession,
            long receiveGeneration,
            long receiveSequence,
            string rawText,
            SocketResponse? decoded)
        {
            if (!IsReceiveSessionCurrent(receiveSession, receiveGeneration))
                return;

            if (!receiveSession.TryBeginOrBufferReceive(receiveSequence, rawText, decoded))
                return;

            var currentSequence = receiveSequence;
            var currentText = rawText;
            var currentDecoded = decoded;
            while (true)
            {
                try
                {
                    if (IsReceiveSessionCurrent(receiveSession, receiveGeneration))
                        DispatchDecodedSocketMessage(receiveSession, receiveGeneration, currentSequence, currentText, currentDecoded);
                }
                catch (Exception ex)
                {
                    ReportHandlerFailure("receive", ex);
                }

                if (!receiveSession.TryAdvanceReceive(out var next))
                    return;

                currentSequence = next.Sequence;
                currentText = next.RawText;
                currentDecoded = next.Decoded;
            }
        }

        private void DispatchDecodedSocketMessage(
            TransportSession receiveSession,
            long receiveGeneration,
            long receiveSequence,
            string rawText,
            SocketResponse? decoded)
        {
            if (_options.LogRawSocketMessages
                && Debugger.Instance.HasDebugHandlers
                && (_options.LogBroadcastSocketMessages || IsAllowedControlLogEvent(decoded)))
            {
                Debugger.Instance.Log(this, $"Socket Message Received:\n\t{rawText}");
            }

            // Send Separate heartbeat event
            if (decoded == null) return;
            // Re-check after user debug callbacks and bind the receiving session to the decoded
            // response so downstream channel dispatch cannot deliver it to a replacement session.
            if (!IsReceiveSessionCurrent(receiveSession, receiveGeneration))
                return;
            decoded.ReceiveSession = receiveSession;
            decoded.ReceiveGeneration = receiveGeneration;
            decoded.ReceiveSequence = receiveSequence;

            var matchedHeartbeat = false;
            if (decoded.Ref != null
                && string.Equals(decoded.Topic, "phoenix", StringComparison.Ordinal)
                && string.Equals(decoded._event, ChannelEventReply, StringComparison.Ordinal))
            {
                lock (_transportStateLock)
                {
                    if (_pendingHeartbeat is { } pending
                        && pending.Session.Active
                        && ReferenceEquals(pending.Session, _activeSession)
                        && ReferenceEquals(pending.Session, receiveSession)
                        && decoded.Ref == pending.Ref)
                    {
                        _pendingHeartbeat = null;
                        matchedHeartbeat = true;
                    }
                }
            }
            if (matchedHeartbeat)
            {
                NotifyHeartbeatReceived(decoded);
                return;
            }

            decoded.Json = rawText;
            NotifyMessageReceived(decoded);
        }

        private static bool IsAllowedControlLogEvent(SocketResponse? decoded)
        {
            if (decoded == null)
                return false;

            var ev = decoded._event;
            return ev == ChannelEventReply
                || ev == ChannelEventSystem
                || ev == ChannelEventPresenceState
                || ev == ChannelEventPresenceDiff
                || ev == ChannelEventClose
                || ev == ChannelEventError
                || ev == ChannelEventPostgresChanges;
        }

        /// <summary>
        /// Handles socket errors, increments reconnection count if a connection has been established at least once.
        /// </summary>
        /// <param name="disconnectionInfo"></param>
        /// <exception cref="Exception"></exception>
        private void HandleSocketError(DisconnectionInfo? disconnectionInfo = null) =>
            HandleSocketErrorForInvalidation(disconnectionInfo, expectedInvalidatedGeneration: null);

        private void HandleSocketErrorForInvalidation(DisconnectionInfo? disconnectionInfo, long? expectedInvalidatedGeneration)
        {
            if (expectedInvalidatedGeneration is { } expectedGen && !IsInvalidationCurrent(expectedGen))
                return;

            switch (_hasSuccessfullyConnectedOnce)
            {
                case true:
                    {
                        _isReconnecting = true;
                        _connection.ReconnectTimeout = _options.ReconnectAfterInterval(++_reconnectionAttempts);
                        if (Debugger.Instance.HasDebugHandlers)
                        {
                            var nextInterval = DateTime.Now.AddSeconds(_connection.ReconnectTimeout.Value.Seconds).ToLocalTime();
                            Debugger.Instance.Log(this, $"Next reconnection attempt will occur at: {nextInterval}");
                        }
                        if (expectedInvalidatedGeneration is { } gen)
                            NotifySocketStateChangeForInvalidation(SocketState.Error, gen);
                        else
                            NotifySocketStateChange(SocketState.Error);
                        break;
                    }
                case false when disconnectionInfo is { Exception: not RealtimeException }:
                    NotifyErrorOccurred(RealtimeException.FromDisconnectionInfo(disconnectionInfo));
                    break;
            }
        }

        /// <summary>
        /// Begins the reconnection thread with a progressively increasing interval.
        /// </summary>
        private void HandleSocketClosed(DisconnectionInfo? disconnectionInfo = null) =>
            HandleSocketClosedForInvalidation(disconnectionInfo, expectedInvalidatedGeneration: null);

        private void HandleSocketClosedForInvalidation(DisconnectionInfo? disconnectionInfo, long? expectedInvalidatedGeneration)
        {
            if (expectedInvalidatedGeneration is { } expectedGen && !IsInvalidationCurrent(expectedGen))
                return;

            if (Debugger.Instance.HasDebugHandlers)
                Debugger.Instance.Log(this, $"Socket Closed at {DateTime.Now.ToLocalTime()}", disconnectionInfo?.Exception);

            if (expectedInvalidatedGeneration is { } gen)
                NotifySocketStateChangeForInvalidation(SocketState.Close, gen);
            else
                NotifySocketStateChange(SocketState.Close);
        }

        #endregion

        /// <summary>
        /// Generates an incrementing identifier for message references - this reference is used
        /// to coordinate requests with their responses.
        /// </summary>
        /// <returns></returns>
        public string MakeMsgRef() => Interlocked.Increment(ref _msgRef).ToString(CultureInfo.InvariantCulture);

        /// <summary>
        /// Returns the expected reply event name based off a generated message ref.
        /// </summary>
        /// <param name="msgRef"></param>
        /// <returns></returns>
        string IRealtimeSocket.ReplyEventName(string msgRef) => $"chan_reply_{msgRef}";

        /// <summary>
        /// Dispose of the web socket connection.
        /// </summary>
        private async void DisposeConnection()
        {
            InvalidateTransportConnection();
            await _connection.Stop(WebSocketCloseStatus.NormalClosure, string.Empty);
            _connection.Dispose();
        }

        /// <summary>
        /// Flushes `Push` requests added while a socket was disconnected.
        /// </summary>
        private void FlushBuffer()
        {
            var flushedCount = 0;
            lock (_bufferLock)
            {
                var currentSession = Volatile.Read(ref _activeSession);
                if (currentSession == null || !currentSession.Active || currentSession.Socket.State != WebSocketState.Open || _buffer.Count == 0)
                    return;
                for (var i = 0; i < _buffer.Count; i++)
                {
                    var buffered = _buffer[i];
                    if (buffered.ShouldSend == null || buffered.ShouldSend())
                    {
                        _sendQueue.Enqueue(new QueuedSend(buffered, currentSession));
                        flushedCount++;
                    }
                }
                _buffer.Clear();
            }

            if (flushedCount == 0) return;
            if (Debugger.Instance.HasDebugHandlers)
                Debugger.Instance.Log(this,
                    $"Socket Flushing Buffer: Connection has been reestablished and socket is sending {flushedCount} messages");
            TryScheduleSendDrain();
        }
    }
}

using Newtonsoft.Json;
using Newtonsoft.Json.Linq;
using Supabase.Realtime.Interfaces;
using Supabase.Realtime.Socket;
using System;
using System.Collections;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Numerics;
using System.Threading;
using System.Timers;
using Timer = System.Timers.Timer;
namespace Supabase.Realtime.Channel
{
/// <summary>
/// Class representation of a single request sent to the Socket server.
///
/// `Push` also adds additional functionality for retrying, timeouts, and listeners
/// for its associated response from the server.
/// </summary>
public class Push : IRealtimePush<RealtimeChannel, SocketResponse>
{
    /// <summary>
    /// Flag representing the `sent` state of a request.
    /// </summary>
    public bool IsSent { get; private set; }

    /// <summary>
    /// Invoked when this `Push` has not been responded to within the timeout interval.
    /// </summary>
    public event EventHandler? OnTimeout;

    /// <summary>
    /// Accessor for the returned Socket Response
    /// </summary>
    public IRealtimeSocketResponse? Response { get; private set; }

    /// <summary>
    /// The associated channel.
    /// </summary>
    public RealtimeChannel Channel { get; }

    private string? Type { get; }

    /// <summary>
    /// The event requested.
    /// </summary>
    public string EventName { get; }

    /// <summary>
    /// Payload of data to be sent.
    /// </summary>
    public object? Payload { get; }

    /// <summary>
    /// Represents the Pushed (sent) Message
    /// </summary>
    public SocketRequest? Message { get; private set; }

    /// <summary>
    /// Ref Of this Message
    /// </summary>
    public string? Ref
    {
        get => Volatile.Read(ref _ref);
        private set => Volatile.Write(ref _ref, value);
    }

    /// <summary>
    /// Optional independent extra guard validated right before encoding and transport send.
    /// Preserved across channel lease replacements.
    /// </summary>
    internal Func<bool>? SendGuard { get; set; }

    /// <summary>
    /// Attempt/lease-specific guard installed by <see cref="RealtimeChannel"/> and cleanly replaced
    /// on rejoin or resend without accumulating nested delegates or retaining obsolete leases.
    /// </summary>
    internal Func<bool>? ChannelAttemptGuard { get; set; }

    private int _channelRegistrationToken;
    internal void SetChannelRegistrationToken(int token) => Volatile.Write(ref _channelRegistrationToken, token);

    internal readonly struct AdmissionSettlement
    {
        public readonly long AdmissionSequence;
        public readonly object? TransmittedSubscriptionToken;
        public readonly int TransmittedJoinAttempt;
        public readonly SocketResponse? Response;

        public AdmissionSettlement(
            long admissionSequence,
            object? transmittedSubscriptionToken,
            int transmittedJoinAttempt,
            SocketResponse? response)
        {
            AdmissionSequence = admissionSequence;
            TransmittedSubscriptionToken = transmittedSubscriptionToken;
            TransmittedJoinAttempt = transmittedJoinAttempt;
            Response = response;
        }
    }

    internal bool TryAcceptChannelRegistration(int expectedGeneration, int token, Func<bool>? channelAttemptGuard)
    {
        lock (_completionGate)
        {
            if (_terminated != 0 || Volatile.Read(ref _sendGeneration) != expectedGeneration)
                return false;
            ChannelAttemptGuard = channelAttemptGuard;
            Volatile.Write(ref _channelRegistrationToken, token);
            var admit = OnAdmittedLocked;
            if (admit != null)
            {
                var previous = _admissionSequence;
                _admissionSequence = admit(previous);
            }
            return true;
        }
    }

    internal void RecordInitialAdmissionLocked()
    {
        var admit = OnAdmittedLocked;
        if (admit == null)
            return;
        lock (_completionGate)
        {
            var previous = _admissionSequence;
            _admissionSequence = admit(previous);
        }
    }

    private AdmissionSettlement ConsumeAdmissionSettlementLocked(SocketResponse? response)
    {
        var seq = _admissionSequence;
        if (seq == 0)
            return default;
        _admissionSequence = 0;
        return new AdmissionSettlement(seq, TransmittedSubscriptionToken, TransmittedJoinAttempt, response);
    }

    private void NotifyAdmissionSettled(in AdmissionSettlement settlement)
    {
        if (settlement.AdmissionSequence != 0)
            OnAdmissionSettled?.Invoke(settlement);
    }

    private bool IsSendGuardValid()
    {
        var independent = SendGuard;
        if (independent != null && !independent())
            return false;
        var channelGuard = ChannelAttemptGuard;
        return channelGuard == null || channelGuard();
    }

    internal object? TransmittedSubscriptionToken { get; private set; }
    internal int TransmittedJoinAttempt { get; private set; } = -1;
    internal Func<long, long>? OnAdmittedLocked;
    internal Action<AdmissionSettlement>? OnAdmissionSettled;

    private long _admissionSequence;
    private string? _ref;
    private string? _msgRefEvent;
    private int _timeoutMs;
    private readonly object _completionGate = new();
    private int _sendGeneration;
    // 0 = not yet writing, 1 = SendAsync in flight, 2 = transmitted.
    private int _sendPhase;
    private bool _completed;
    // Sticky terminal flag for non-join pushes (timeout, abort, cancel, or completion):
    // once set, a racing buffered-to-send transition cannot resurrect and transmit the push.
    private int _terminated;
    private SocketResponse? _pendingPresenceDiff;
    private RealtimeSocket.TransportSession? _sendStartSession;
    private long _minPresenceDiffReceiveSequence = -1;
    private Dictionary<string, JValue>? _requiredPresenceMetadata;
    private Dictionary<string, JToken>? _expectedPresenceFields;
    private bool _hasStructuredExpectedMetadata;
    private bool _disablePresenceDiffAckFallback;
    private Timer? _timer;
    private IRealtimeSocket.MessageEventHandler? _activeMessageHandler;

    private static readonly string[] PresenceSessionMetadataKeys =
    {
        "sessionNonce",
        "session_nonce",
        "sessionId",
        "session_id",
    };

    private readonly IRealtimeSocket _socket;
        
    /// <summary>
    /// Handlers for notifications of message events.
    /// </summary>
    private readonly HandlerList<IRealtimePush<RealtimeChannel, SocketResponse>.MessageEventHandler> _messageEventHandlers = new();

    /// <summary>
    /// Initializes a single request that will be `Pushed` to the Socket server.
    /// </summary>
    /// <param name="socket"></param>
    /// <param name="channel"></param>
    /// <param name="eventName"></param>
    /// <param name="type"></param>
    /// <param name="payload"></param>
    /// <param name="timeoutMs"></param>
    public Push(IRealtimeSocket socket, RealtimeChannel channel, string eventName, string? type = null,
        object? payload = null, int timeoutMs = Constants.DefaultTimeout)
    {
        ValidateTimeout(timeoutMs);
        _socket = socket;
        _timeoutMs = timeoutMs;
            
        Channel = channel;
        Type = type;
        EventName = eventName;
        Payload = payload;
        if (eventName == Constants.ChannelEventPresence)
        {
            if (string.Equals(type, "track", StringComparison.Ordinal))
            {
                if (TryExtractNestedTrackPayload(payload, out var trackPayload))
                    SetPresenceCorrelation(trackPayload, sessionKeysOnly: false);
            }
            else if (string.Equals(type, "untrack", StringComparison.Ordinal))
            {
                // Generic untrack pushes (e.g. channel.Send(Presence, "untrack", ...)) lack
                // confirmed session metadata and must not complete on another session's leave diff.
                // RealtimePresence.Untrack() explicitly enables correlation via SetPresenceCorrelation
                // when the current subscription has confirmed session identity metadata.
                DisablePresenceDiffAckFallback();
            }
        }
    }

    private bool TryExtractNestedTrackPayload(object? outerPayload, out object? innerPayload)
    {
        if (outerPayload is IDictionary dict)
        {
            if (dict.Contains("payload"))
            {
                innerPayload = dict["payload"];
                return true;
            }

            foreach (DictionaryEntry entry in dict)
            {
                if (entry.Key is string key && string.Equals(key, "payload", StringComparison.OrdinalIgnoreCase))
                {
                    innerPayload = entry.Value;
                    return true;
                }
            }

            innerPayload = null;
            return false;
        }

        var outerObj = TryConvertToJObject(outerPayload);
        if (outerObj != null && outerObj.TryGetValue("payload", StringComparison.OrdinalIgnoreCase, out var nested))
        {
            innerPayload = nested;
            return true;
        }

        innerPayload = null;
        return false;
    }

    internal void DisablePresenceDiffAckFallback()
    {
        _requiredPresenceMetadata = null;
        _expectedPresenceFields = null;
        _hasStructuredExpectedMetadata = false;
        _disablePresenceDiffAckFallback = true;
    }

    internal void SetPresenceCorrelation(object? payload, bool sessionKeysOnly)
    {
        _requiredPresenceMetadata = null;
        _expectedPresenceFields = null;
        _hasStructuredExpectedMetadata = false;
        _disablePresenceDiffAckFallback = false;
        if (payload == null)
        {
            if (sessionKeysOnly)
                _disablePresenceDiffAckFallback = true;
            return;
        }

        var payloadObj = payload is JObject directObj ? directObj : TryConvertToJObject(payload);
        if (payloadObj == null)
        {
            // A non-null presence payload whose correlation snapshot failed strict parsing
            // (e.g. an unparseable raw token) must not fall back to accepting unrelated diffs;
            // require an explicit matching phx_reply instead.
            _disablePresenceDiffAckFallback = true;
            return;
        }

        Dictionary<string, JValue>? required = null;
        Dictionary<string, JToken>? expected = null;
        var hasStructuredExpected = false;
        foreach (var prop in payloadObj.Properties())
        {
            if (string.Equals(prop.Name, "phx_ref", StringComparison.OrdinalIgnoreCase))
                continue;

            if (!sessionKeysOnly)
            {
                expected ??= new Dictionary<string, JToken>(StringComparer.Ordinal);
                expected[prop.Name] = prop.Value;
                if (prop.Value is JObject || prop.Value is JArray)
                    hasStructuredExpected = true;
            }

            if (prop.Value is JValue { Value: not null } scalar && IsPresenceSessionMetadataKey(prop.Name))
            {
                var text = scalar.ToString(CultureInfo.InvariantCulture);
                if (!string.IsNullOrWhiteSpace(text))
                {
                    required ??= new Dictionary<string, JValue>(StringComparer.OrdinalIgnoreCase);
                    required[prop.Name] = scalar;
                }
            }
        }

        if (sessionKeysOnly && required == null)
        {
            // Without confirmed session identity metadata (e.g. Untrack after a session-less
            // or rejected Track), key-only leave diffs can match another overlapping session.
            _disablePresenceDiffAckFallback = true;
            return;
        }

        _requiredPresenceMetadata = required;
        _expectedPresenceFields = expected;
        _hasStructuredExpectedMetadata = hasStructuredExpected;
    }

    private static bool IsPresenceSessionMetadataKey(string name)
    {
        for (var i = 0; i < PresenceSessionMetadataKeys.Length; i++)
        {
            if (string.Equals(name, PresenceSessionMetadataKeys[i], StringComparison.OrdinalIgnoreCase))
                return true;
        }
        return false;
    }

    private JObject? TryConvertToJObject(object? value)
    {
        if (value == null)
            return null;
        try
        {
            if (value is JRaw raw && raw.Value is string rawJson)
                return ParseCorrelationJObject(rawJson);

            var settings = Channel?.Options?.SerializerSettings;
            var json = settings != null
                ? JsonConvert.SerializeObject(value, settings)
                : JsonConvert.SerializeObject(value);
            return ParseCorrelationJObject(json);
        }
        catch
        {
            return value is JObject existing ? existing : null;
        }
    }

    private static JObject? ParseCorrelationJObject(string json) =>
        PrecisionJsonReader.TryParseJObject(json, out var parsed) ? parsed : null;

    private static void ValidateTimeout(int timeoutMs)
    {
        if (timeoutMs <= 0)
            throw new ArgumentOutOfRangeException(nameof(timeoutMs), timeoutMs, "Push timeout must be greater than zero.");
    }

    /// <summary>
    /// Resends a `Push` request, starting a fresh generation even if a previous attempt timed out or completed.
    /// </summary>
    /// <param name="timeoutMs"></param>
    public void Resend(int timeoutMs = Constants.DefaultTimeout)
    {
        ValidateTimeout(timeoutMs);
        this._timeoutMs = timeoutMs;
        SendInternal(resetTerminated: true);
    }

    /// <summary>
    /// Invoked if this push is aborted before transmission because its owning channel or join attempt retired.
    /// </summary>
    internal event EventHandler? OnCancelled;

    /// <summary>
    /// Sends a `Push` request and initializes the Timeout.
    /// </summary>
    public void Send() => SendInternal(resetTerminated: false);

    internal void SendIfTokenMatches(int expectedToken) =>
        SendInternal(resetTerminated: false, expectedToken: expectedToken);

    internal void SendRegisteredResend(int expectedToken, int preResendGeneration)
    {
        if (expectedToken == 0)
            return;
        SendInternal(resetTerminated: false, expectedToken: expectedToken, preResendGeneration: preResendGeneration);
    }

    private void SendInternal(bool resetTerminated, int expectedToken = 0, int? preResendGeneration = null)
    {
        ValidateTimeout(_timeoutMs);
        var isJoin = EventName == Constants.ChannelEventJoin;
        var activeRegistrationToken = expectedToken;
        if (!isJoin && resetTerminated)
        {
            var disposedBeforeReset = false;
            var previousRegistrationToken = 0;
            Timer? timerBeforeReset = null;
            SocketRequest? messageBeforeReset = null;
            lock (_completionGate)
            {
                if (Channel.IsDisposed)
                {
                    disposedBeforeReset = true;
                }
                else
                {
                    timerBeforeReset = _timer;
                    _timer = null;
                    messageBeforeReset = Message;
                    Message = null;
                    Response = null;
                    IsSent = false;
                    DetachMessageHandlerLocked();
                    Ref = null;
                    _msgRefEvent = null;
                    ChannelAttemptGuard = null;
                    TransmittedSubscriptionToken = null;
                    TransmittedJoinAttempt = -1;
                    previousRegistrationToken = Interlocked.Exchange(ref _channelRegistrationToken, 0);
                    _terminated = 0;
                    _completed = false;
                    _sendPhase = 0;
                    _sendStartSession = null;
                    _minPresenceDiffReceiveSequence = -1;
                    _pendingPresenceDiff = null;
                    preResendGeneration = Interlocked.Increment(ref _sendGeneration);
                }
            }
            DisposeTimer(timerBeforeReset);
            if (messageBeforeReset != null && _socket is RealtimeSocket prevSocket)
                prevSocket.RemoveBufferedRequest(messageBeforeReset);

            if (disposedBeforeReset)
            {
                Abort();
                return;
            }

            var registration = Channel.TryRegisterResend(
                this,
                preResendGeneration!.Value,
                previousRegistrationToken,
                out activeRegistrationToken);
            if (registration == RealtimeChannel.ResendRegistrationResult.Superseded)
                return;

            if (registration == RealtimeChannel.ResendRegistrationResult.Rejected)
            {
                AbortIfGenerationMatches(preResendGeneration.Value);
                return;
            }

            if (registration == RealtimeChannel.ResendRegistrationResult.Buffered)
            {
                Timer? replacedBufferedTimer = null;
                var shouldAbortBuffered = false;
                var shouldReleaseBuffered = false;
                lock (_completionGate)
                {
                    if (Channel.IsDisposed)
                    {
                        shouldAbortBuffered = true;
                    }
                    else if (_terminated == 0
                        && preResendGeneration is { } bufferedGen
                        && Volatile.Read(ref _sendGeneration) == bufferedGen
                        && Volatile.Read(ref _channelRegistrationToken) == activeRegistrationToken)
                    {
                        replacedBufferedTimer = StartTimeoutLocked(bufferedGen);
                    }
                    else if (_terminated != 0
                        && Volatile.Read(ref _channelRegistrationToken) == activeRegistrationToken)
                    {
                        // Only release when this registration actually terminated; if join completion
                        // already promoted and sent this push, _sendGeneration advanced while the
                        // preserved registration token is still live and must stay tracked.
                        shouldReleaseBuffered = true;
                    }
                }
                DisposeTimer(replacedBufferedTimer);
                if (shouldAbortBuffered)
                    AbortIfTokenMatches(activeRegistrationToken);
                else if (shouldReleaseBuffered && activeRegistrationToken != 0)
                    Channel.ReleasePush(this, activeRegistrationToken);
                return;
            }

            // SendNow was enqueued into Channel._pendingSends under _lifecycleLock so promoted
            // buffered pushes and earlier sends always hit the socket in strict FIFO order.
            Channel.DrainPendingSends();
            return;
        }

        if (!isJoin && (Channel.IsDisposed || !IsSendGuardValid()))
        {
            AbortIfTokenMatches(activeRegistrationToken);
            return;
        }

        int generation;
        string? sentRef;
        Timer? oldTimer;
        var abortedDuringStart = false;
        var skippedDuringStart = false;
        var releaseSkippedRegistration = false;
        lock (_completionGate)
        {
            if (!isJoin && activeRegistrationToken != 0 && Volatile.Read(ref _channelRegistrationToken) != activeRegistrationToken)
            {
                skippedDuringStart = true;
                generation = 0;
                sentRef = null;
                oldTimer = null;
            }
            else if (!isJoin && Channel.IsDisposed)
            {
                abortedDuringStart = true;
                generation = 0;
                sentRef = null;
                oldTimer = null;
            }
            else if (!isJoin && preResendGeneration.HasValue && (_terminated != 0 || Volatile.Read(ref _sendGeneration) != preResendGeneration.Value))
            {
                skippedDuringStart = true;
                releaseSkippedRegistration = _terminated != 0
                    && Volatile.Read(ref _channelRegistrationToken) == activeRegistrationToken;
                generation = 0;
                sentRef = null;
                oldTimer = null;
            }
            else
            {
                if (!isJoin && _terminated != 0)
                {
                    if (!resetTerminated)
                        return;
                    _terminated = 0;
                }

                _sendPhase = 0;
                _sendStartSession = null;
                _minPresenceDiffReceiveSequence = -1;
                _completed = false;
                _pendingPresenceDiff = null;
                var subscriptionToken = isJoin ? null : Channel.CurrentSubscriptionToken;
                TransmittedSubscriptionToken = subscriptionToken;
                TransmittedJoinAttempt = Channel.GetSubscriptionAttempt(subscriptionToken);
                IsSent = true;
                generation = Interlocked.Increment(ref _sendGeneration);
                oldTimer = StartTimeoutLocked(generation);
                sentRef = Ref;
            }
        }
        DisposeTimer(oldTimer);
        if (abortedDuringStart)
        {
            AbortIfTokenMatches(activeRegistrationToken);
            return;
        }
        if (skippedDuringStart)
        {
            if (releaseSkippedRegistration && activeRegistrationToken != 0)
                Channel.ReleasePush(this, activeRegistrationToken);
            return;
        }

        Func<bool> shouldSend = isJoin
            ? () => Volatile.Read(ref _sendGeneration) == generation && Channel.IsJoinPushCurrent(this)
            : () => Volatile.Read(ref _sendGeneration) == generation
                && Volatile.Read(ref _terminated) == 0
                && !Channel.IsDisposed
                && IsSendGuardValid();

        Func<bool> tryBeginSend = () => TryMarkSendStarting(generation, isJoin);
        Action<RealtimeSocket.TransportSession>? onSendStartingSession = isJoin && sentRef != null
            ? session => Channel.RecordJoinSendStarting(sentRef, session)
            : null;
        Action? onTransmitted = isJoin && sentRef != null
            ? () => Channel.RecordTransmittedJoinRef(sentRef)
            : null;
        Action? onTransmittedOutsideLocks = isJoin
            ? null
            : () => MarkTransmittedAndReconcile(generation);
        Action? onSendFailed = isJoin
            ? (sentRef != null ? () => Channel.ClearInFlightJoinWrite(sentRef) : null)
            : () => MarkSendFailed(generation);

        var request = new SocketRequest
        {
            Topic = Channel.Topic,
            Type = Type,
            Event = EventName,
            Payload = Payload,
            Ref = sentRef,
            JoinRef = isJoin ? sentRef : null,
            ShouldSend = shouldSend,
            OnSendStartingSession = onSendStartingSession,
            TryBeginSend = tryBeginSend,
            OnTransmitted = onTransmitted,
            OnTransmittedOutsideLocks = onTransmittedOutsideLocks,
            OnSendFailed = onSendFailed,
            OnTransmittedSession = isJoin && sentRef != null ? session => Channel.RecordTransmittedSession(sentRef, session) : null,
        };

        SocketRequest? supersededMessage;
        lock (_completionGate)
        {
            if (Volatile.Read(ref _sendGeneration) != generation || (!isJoin && _terminated != 0))
                return;
            supersededMessage = Message;
            Message = request;
        }

        if (supersededMessage != null && _socket is RealtimeSocket rtSock)
            rtSock.RemoveBufferedRequest(supersededMessage);

        _socket.Push(request);
        if (!isJoin && !request.HandledByRealtimeSocketQueue)
            MarkTransmittedAndReconcile(generation);
    }

    private bool TryMarkSendStarting(int generation) =>
        TryMarkSendStarting(generation, EventName == Constants.ChannelEventJoin);

    private bool TryMarkSendStarting(int generation, bool isJoin)
    {
        lock (_completionGate)
        {
            if (Volatile.Read(ref _sendGeneration) != generation || _completed || _sendPhase != 0)
                return false;

            if (isJoin)
            {
                if (!Channel.IsJoinPushCurrent(this))
                    return false;
                _sendPhase = 1;
                return true;
            }

            if (_terminated != 0
                || Channel.IsDisposed
                || !IsSendGuardValid())
                return false;
            _sendPhase = 1;
            _pendingPresenceDiff = null;
            if (_socket is RealtimeSocket rtSocket && rtSocket.ActiveSession is { } activeSession)
            {
                _sendStartSession = activeSession;
                _minPresenceDiffReceiveSequence = activeSession.CurrentReceiveSequence;
            }
            else
            {
                _sendStartSession = null;
                _minPresenceDiffReceiveSequence = -1;
            }
            return true;
        }
    }

    private void MarkSendFailed(int generation)
    {
        lock (_completionGate)
        {
            if (Volatile.Read(ref _sendGeneration) != generation || _completed)
                return;
            _sendPhase = 0;
            _sendStartSession = null;
            _minPresenceDiffReceiveSequence = -1;
            _pendingPresenceDiff = null;
        }
    }

    private void MarkTransmittedAndReconcile(int generation)
    {
        SocketResponse? deferredDiff = null;
        Timer? timerToDispose = null;
        var registrationToken = 0;
        AdmissionSettlement settlement = default;
        lock (_completionGate)
        {
            if (Volatile.Read(ref _sendGeneration) != generation || _completed)
                return;

            _sendPhase = 2;
            if (_pendingPresenceDiff != null)
            {
                var candidate = _pendingPresenceDiff;
                _pendingPresenceDiff = null;
                if (Channel.IsDisposed
                    || !IsSendGuardValid()
                    || Interlocked.CompareExchange(ref candidate.PresenceDiffClaimed, 1, 0) != 0)
                    return;

                deferredDiff = candidate;
                registrationToken = Volatile.Read(ref _channelRegistrationToken);
                _completed = true;
                _terminated = 1;
                timerToDispose = _timer;
                _timer = null;
                DetachMessageHandlerLocked();
                Response = deferredDiff;
                settlement = ConsumeAdmissionSettlementLocked(deferredDiff);
            }
        }

        if (deferredDiff != null)
            FinishCompletionOutsideLock(timerToDispose, registrationToken, deferredDiff, in settlement);
    }

    /// <summary>
    /// Keeps an internal timer for raising an event if this message is not responded to.
    /// </summary>
    internal void StartTimeout(int timeoutMs)
    {
        ValidateTimeout(timeoutMs);
        _timeoutMs = timeoutMs;
        StartTimeout();
    }

    /// <summary>
    /// Keeps an internal timer for raising an event if this message is not responded to.
    /// </summary>
    internal void StartTimeout()
    {
        ValidateTimeout(_timeoutMs);
        Timer? oldTimer;
        lock (_completionGate)
        {
            if (EventName != Constants.ChannelEventJoin && _terminated != 0)
                return;
            oldTimer = StartTimeoutLocked(Volatile.Read(ref _sendGeneration));
        }
        DisposeTimer(oldTimer);
    }

    private void DetachMessageHandlerLocked()
    {
        var handler = _activeMessageHandler;
        if (handler != null)
        {
            _activeMessageHandler = null;
            _socket.RemoveMessageReceivedHandler(handler);
        }
    }

    private Timer? StartTimeoutLocked(int generation)
    {
        ValidateTimeout(_timeoutMs);
        var timer = new Timer(_timeoutMs) { AutoReset = false };
        var capturedGeneration = generation;
        timer.Elapsed += (_, _) => HandleTimeoutForGeneration(capturedGeneration);
        var oldTimer = _timer;
        _timer = null;
        DetachMessageHandlerLocked();
        Ref = _socket.MakeMsgRef();
        _msgRefEvent = _socket.ReplyEventName(Ref);
        IRealtimeSocket.MessageEventHandler handler = (sender, message) =>
            HandleSocketMessageReceived(sender, message, capturedGeneration);
        _activeMessageHandler = handler;
        _socket.AddMessageReceivedHandler(handler);
        _timer = timer;
        timer.Start();
        return oldTimer;
    }

    private static void DisposeTimer(Timer? timer)
    {
        if (timer == null)
            return;
        timer.Stop();
        timer.Dispose();
    }

    /// <summary>
    /// Handles when a socket message is received for this push.
    /// </summary>
    /// <param name="sender"></param>
    /// <param name="message"></param>
    /// <param name="expectedGeneration"></param>
    private void HandleSocketMessageReceived(IRealtimeSocket sender, SocketResponse message, int expectedGeneration)
    {
        if (sender is RealtimeSocket rtSocket
            && !rtSocket.IsReceiveSessionCurrent(message.ReceiveSession, message.ReceiveGeneration))
            return;

        var isJoin = EventName == Constants.ChannelEventJoin;
        Timer? timerToDispose = null;
        var registrationToken = 0;
        AdmissionSettlement settlement = default;
        if (isJoin)
        {
            // Join pushes only complete on phx_reply matching both topic and non-null ref;
            // null-ref broadcasts or same-ref presence_state must never detach the join ACK listener.
            lock (_completionGate)
            {
                var expectedRef = Ref;
                if (Volatile.Read(ref _sendGeneration) != expectedGeneration
                    || _completed
                    || expectedRef == null
                    || message._event != Constants.ChannelEventReply
                    || message.Topic != Channel.Topic
                    || message.Ref != expectedRef)
                    return;

                // Database subscriptions need a second, system confirmation after the
                // join ACK. The channel cancels this deadline when that arrives.
                // Non-Postgres joins are complete once the ACK arrives, so mark _completed
                // atomically under _completionGate so a queued timer callback cannot fault the join.
                if (Channel.PostgresChangesOptions.Count == 0)
                {
                    _completed = true;
                    timerToDispose = _timer;
                    _timer = null;
                }
                DetachMessageHandlerLocked();
                Response = message;
            }
        }
        else
        {
            int registrationTokenAtEntry;
            lock (_completionGate)
            {
                if (Volatile.Read(ref _sendGeneration) != expectedGeneration
                    || _completed
                    || _terminated != 0)
                    return;
                // Mid-resend reservation clears Ref and resets _sendPhase to 0 before
                // Channel.TryRegisterResend installs the new lease guard; never let a
                // snapshotted listener abort or complete a push in that window.
                if (Ref == null && _sendPhase == 0)
                    return;
                registrationTokenAtEntry = Volatile.Read(ref _channelRegistrationToken);
            }

            if (Channel.IsDisposed || !IsSendGuardValid())
            {
                AbortIfTokenMatches(registrationTokenAtEntry);
                return;
            }

            // Needs to verify if realtime server won't send the message below anymore after receive a track presence event
            // {"ref":"bd07efe5-ca06-4257-b080-79779c6f76c4","event":"phx_reply","payload":{"status":"ok","response":{}},"topic":"realtime:online-users"}
            // the message was used to stop timeout handler
            // All tests still work on version before 2.34.21
            var isPresenceDiff = MatchesPresenceDiffAck(message);
            lock (_completionGate)
            {
                if (Volatile.Read(ref _sendGeneration) != expectedGeneration
                    || _completed
                    || _terminated != 0)
                    return;

                if (isPresenceDiff)
                {
                    if (_sendPhase == 0)
                        return;
                    // Reject fallback presence_diff frames received before this generation began
                    // transmitting (e.g., an earlier diff paused in a deferred decoder while a
                    // newer resend transmitted on the same session).
                    if (message.ReceiveSession != null
                        && message.ReceiveSequence >= 0
                        && _sendStartSession != null
                        && (!ReferenceEquals(message.ReceiveSession, _sendStartSession)
                            || message.ReceiveSequence < _minPresenceDiffReceiveSequence))
                        return;
                    if (_sendPhase == 1)
                    {
                        // Write is currently in flight: retain an unclaimed diff and reconcile once SendAsync succeeds.
                        if (Volatile.Read(ref message.PresenceDiffClaimed) == 0
                            && (_pendingPresenceDiff == null || Volatile.Read(ref _pendingPresenceDiff.PresenceDiffClaimed) != 0))
                            _pendingPresenceDiff = message;
                        return;
                    }
                    if (Interlocked.CompareExchange(ref message.PresenceDiffClaimed, 1, 0) != 0)
                        return;
                }
                else
                {
                    var expectedRef = Ref;
                    if (expectedRef == null
                        || message._event != Constants.ChannelEventReply
                        || message.Topic != Channel.Topic
                        || message.Ref != expectedRef)
                        return;
                }

                registrationToken = Volatile.Read(ref _channelRegistrationToken);
                _completed = true;
                _terminated = 1;
                _pendingPresenceDiff = null;
                timerToDispose = _timer;
                _timer = null;
                DetachMessageHandlerLocked();
                Response = message;
                settlement = ConsumeAdmissionSettlementLocked(message);
            }
        }

        FinishCompletionOutsideLock(timerToDispose, registrationToken, message, in settlement);
    }

    private bool MatchesPresenceDiffAck(SocketResponse message)
    {
        if (_disablePresenceDiffAckFallback
            || EventName != Constants.ChannelEventPresence
            || message is not { Event: Constants.EventType.PresenceDiff }
            || message.Topic != Channel.Topic
            || Volatile.Read(ref message.PresenceDiffClaimed) != 0)
            return false;

        var currentJoinRef = Channel.JoinPush?.Ref;
        if ((message.JoinRef != null && (currentJoinRef == null || message.JoinRef != currentJoinRef))
            || (message.Ref != null && (currentJoinRef == null || message.Ref != currentJoinRef)))
            return false;

        var key = Channel.PresenceOptions?.PresenceKey;
        if (string.IsNullOrEmpty(key))
            return false;

        if (string.Equals(Type, "track", StringComparison.Ordinal))
            return TryGetPresenceEntry(message.Payload?.Joins, key!, out var joinEntry) && MatchesPresenceEntry(joinEntry);

        if (string.Equals(Type, "untrack", StringComparison.Ordinal))
        {
            if (_requiredPresenceMetadata == null
                || !TryGetPresenceEntry(message.Payload?.Leaves, key!, out var leaveEntry)
                || !MatchesPresenceEntry(leaveEntry))
                return false;

            // A presence metadata update emits both a leave for the prior phx_ref and a join for
            // the replacement meta of the same session in a single diff; exclude same-session
            // replacement diffs so a delayed Track() update cannot falsely complete Untrack().
            if (TryGetPresenceEntry(message.Payload?.Joins, key!, out var replacementJoinEntry)
                && (MatchesPresenceEntry(replacementJoinEntry)
                    || IsReplacementForLeavingMeta(leaveEntry, replacementJoinEntry)))
                return false;

            return true;
        }

        return false;
    }

    private bool IsReplacementForLeavingMeta(object? leaveEntry, object? joinEntry)
    {
        HashSet<string>? leavingRefs = null;
        foreach (var meta in EnumeratePresenceMetas(leaveEntry))
        {
            if (!MatchesPresenceMeta(meta))
                continue;
            if (meta.TryGetValue("phx_ref", StringComparison.OrdinalIgnoreCase, out var refToken)
                && refToken is JValue { Value: not null } refVal)
            {
                var phxRef = refVal.ToString();
                if (!string.IsNullOrWhiteSpace(phxRef))
                {
                    leavingRefs ??= new HashSet<string>(StringComparer.Ordinal);
                    leavingRefs.Add(phxRef);
                }
            }
        }

        if (leavingRefs == null)
            return false;

        foreach (var meta in EnumeratePresenceMetas(joinEntry))
        {
            if (meta.TryGetValue("phx_ref_prev", StringComparison.OrdinalIgnoreCase, out var prevToken)
                && prevToken is JValue { Value: not null } prevVal
                && leavingRefs.Contains(prevVal.ToString()))
                return true;
        }

        return false;
    }

    private IEnumerable<JObject> EnumeratePresenceMetas(object? entry)
    {
        if (entry is JObject jEntry)
        {
            if (jEntry.TryGetValue("metas", StringComparison.OrdinalIgnoreCase, out var metasToken)
                && metasToken is JArray metasArray)
            {
                for (var i = 0; i < metasArray.Count; i++)
                {
                    if (metasArray[i] is JObject metaObj)
                        yield return metaObj;
                }
            }
            yield break;
        }

        if (entry is IDictionary dictEntry)
        {
            object? metasObj = null;
            foreach (DictionaryEntry kv in dictEntry)
            {
                if (kv.Key is string k && string.Equals(k, "metas", StringComparison.OrdinalIgnoreCase))
                {
                    metasObj = kv.Value;
                    break;
                }
            }

            if (metasObj is IEnumerable enumerable && metasObj is not string)
            {
                foreach (var item in enumerable)
                {
                    var metaObj = item as JObject ?? TryConvertToJObject(item);
                    if (metaObj != null)
                        yield return metaObj;
                }
            }
        }
    }

    private static bool TryGetPresenceEntry(object? section, string key, out object? entry)
    {
        switch (section)
        {
            case JObject obj:
                if (obj.TryGetValue(key, StringComparison.Ordinal, out var token))
                {
                    entry = token;
                    return true;
                }
                entry = null;
                return false;
            case IDictionary<string, object> dict:
                return dict.TryGetValue(key, out entry);
            case IDictionary nonGeneric:
                if (nonGeneric.Contains(key))
                {
                    entry = nonGeneric[key];
                    return true;
                }
                entry = null;
                return false;
            default:
                entry = null;
                return false;
        }
    }

    private bool AllowUnstructuredPresenceEntry =>
        _requiredPresenceMetadata == null && !_hasStructuredExpectedMetadata;

    private bool MatchesPresenceEntry(object? entry)
    {
        if (entry is JObject jEntry)
        {
            if (!jEntry.TryGetValue("metas", StringComparison.OrdinalIgnoreCase, out var metasToken))
                return AllowUnstructuredPresenceEntry;
            if (metasToken is not JArray metasArray || metasArray.Count == 0)
                return false;

            for (var i = 0; i < metasArray.Count; i++)
            {
                if (metasArray[i] is JObject metaObj && MatchesPresenceMeta(metaObj))
                    return true;
            }
            return false;
        }

        if (entry is IDictionary dictEntry)
        {
            var foundMetas = false;
            object? metasObj = null;
            foreach (DictionaryEntry kv in dictEntry)
            {
                if (kv.Key is string k && string.Equals(k, "metas", StringComparison.OrdinalIgnoreCase))
                {
                    foundMetas = true;
                    metasObj = kv.Value;
                    break;
                }
            }

            if (!foundMetas)
                return AllowUnstructuredPresenceEntry;

            if (metasObj is not IEnumerable enumerable || metasObj is string)
                return false;

            foreach (var item in enumerable)
            {
                var metaObj = item as JObject ?? TryConvertToJObject(item);
                if (metaObj != null && MatchesPresenceMeta(metaObj))
                    return true;
            }
            return false;
        }

        return AllowUnstructuredPresenceEntry;
    }

    private bool MatchesPresenceMeta(JObject meta)
    {
        if (_requiredPresenceMetadata != null)
        {
            foreach (var kv in _requiredPresenceMetadata)
            {
                if (!TryGetProperty(meta, kv.Key, out var actual)
                    || actual == null
                    || actual.Type == JTokenType.Null
                    || !ArePresenceTokensEquivalent(actual, kv.Value))
                    return false;
            }
        }

        if (_expectedPresenceFields != null)
        {
            foreach (var kv in _expectedPresenceFields)
            {
                if (!meta.TryGetValue(kv.Key, StringComparison.Ordinal, out var actual))
                {
                    // Require structured nested metadata (objects and arrays) to be present so
                    // an earlier same-session diff from before those fields existed cannot
                    // falsely acknowledge a newer Track(), while preserving partial-scalar compatibility.
                    if (kv.Value is JObject || kv.Value is JArray)
                        return false;
                    continue;
                }

                if (!ArePresenceTokensEquivalent(actual, kv.Value))
                    return false;
            }
        }

        return true;
    }

    private bool ArePresenceTokensEquivalent(JToken actual, JToken expected)
    {
        if (actual is JObject actualObj && expected is JObject expectedObj)
        {
            if (actualObj.Count != expectedObj.Count)
                return false;

            foreach (var prop in expectedObj.Properties())
            {
                if (!actualObj.TryGetValue(prop.Name, StringComparison.Ordinal, out var actualChild)
                    || !ArePresenceTokensEquivalent(actualChild, prop.Value))
                    return false;
            }
            return true;
        }

        if (actual is JArray actualArr && expected is JArray expectedArr)
        {
            if (actualArr.Count != expectedArr.Count)
                return false;

            for (var i = 0; i < expectedArr.Count; i++)
            {
                if (!ArePresenceTokensEquivalent(actualArr[i], expectedArr[i]))
                    return false;
            }
            return true;
        }

        if (actual is JValue actualVal && expected is JValue expectedVal)
        {
            if (actualVal.Type == JTokenType.Null || expectedVal.Type == JTokenType.Null)
                return actualVal.Type == expectedVal.Type;

            // Evaluate numeric pairs before JToken.DeepEquals because Json.NET converts mixed
            // double/decimal operands to decimal and can round adjacent doubles (e.g. 1.0000000000000002
            // vs 1.0m) to equal values.
            if (IsNumericToken(actualVal) && IsNumericToken(expectedVal))
                return AreNumericTokensEquivalent(actualVal, expectedVal);

            if ((actualVal.Type == JTokenType.Date || expectedVal.Type == JTokenType.Date)
                && TryAreDateTokensEquivalent(actualVal, expectedVal))
                return true;

            if (JToken.DeepEquals(actualVal, expectedVal))
                return true;

            var settings = Channel?.Options?.SerializerSettings;
            var actualJson = NormalizeScalarToJson(actualVal, settings);
            var expectedJson = NormalizeScalarToJson(expectedVal, settings);
            return string.Equals(actualJson, expectedJson, StringComparison.Ordinal);
        }

        return false;
    }

    private static bool IsNumericToken(JValue value) =>
        value.Type == JTokenType.Integer
        || value.Type == JTokenType.Float
        || (value.Type == JTokenType.Raw
            && value.Value is string raw
            && PrecisionJsonReader.TryParseCanonicalDecimal(raw, out _, out _));

    private static bool AreNumericTokensEquivalent(JValue actual, JValue expected) =>
        TryToCanonicalDecimal(actual, out var actualCoeff, out var actualExp)
        && TryToCanonicalDecimal(expected, out var expectedCoeff, out var expectedExp)
        && actualCoeff == expectedCoeff
        && actualExp == expectedExp;

    private static bool TryToCanonicalDecimal(JValue value, out BigInteger coeff, out int exp)
    {
        coeff = BigInteger.Zero;
        exp = 0;

        if (value.Type == JTokenType.Raw && value.Value is string raw)
            return PrecisionJsonReader.TryParseCanonicalDecimal(raw, out coeff, out exp);

        if (TryToBigInteger(value.Value, out var bi))
            return PrecisionJsonReader.TryParseCanonicalDecimal(bi.ToString(CultureInfo.InvariantCulture), out coeff, out exp);

        if (value.Value is decimal dec)
            return PrecisionJsonReader.TryParseCanonicalDecimal(dec.ToString(CultureInfo.InvariantCulture), out coeff, out exp);

        if (value.Value is double d)
        {
            if (double.IsNaN(d) || double.IsInfinity(d))
                return false;
            return PrecisionJsonReader.TryParseCanonicalDecimal(d.ToString("R", CultureInfo.InvariantCulture), out coeff, out exp);
        }

        if (value.Value is float f)
        {
            if (float.IsNaN(f) || float.IsInfinity(f))
                return false;
            return PrecisionJsonReader.TryParseCanonicalDecimal(f.ToString("R", CultureInfo.InvariantCulture), out coeff, out exp);
        }

        return false;
    }

    private static bool TryToBigInteger(object? value, out BigInteger result)
    {
        switch (value)
        {
            case BigInteger bi:
                result = bi;
                return true;
            case long l:
                result = new BigInteger(l);
                return true;
            case ulong ul:
                result = new BigInteger(ul);
                return true;
            case int i:
                result = new BigInteger(i);
                return true;
            case uint ui:
                result = new BigInteger(ui);
                return true;
            case short s:
                result = new BigInteger(s);
                return true;
            case ushort us:
                result = new BigInteger(us);
                return true;
            case sbyte sb:
                result = new BigInteger(sb);
                return true;
            case byte b:
                result = new BigInteger(b);
                return true;
            default:
                result = BigInteger.Zero;
                return false;
        }
    }

    private static string NormalizeScalarToJson(JValue value, JsonSerializerSettings? settings) =>
        settings != null
            ? JsonConvert.SerializeObject(value, settings)
            : JsonConvert.SerializeObject(value);

    private static bool TryAreDateTokensEquivalent(JValue left, JValue right)
    {
        if (TryReadDateOffset(left, out var leftOffset, out var leftHasOffset)
            && TryReadDateOffset(right, out var rightOffset, out var rightHasOffset))
        {
            if (leftHasOffset && rightHasOffset)
                return leftOffset == rightOffset;
            if (!leftHasOffset && !rightHasOffset)
                return leftOffset.DateTime == rightOffset.DateTime;
        }
        return false;
    }

    private static bool TryReadDateOffset(JValue value, out DateTimeOffset result, out bool hasOffset)
    {
        if (value.Value is DateTimeOffset dto)
        {
            result = dto;
            hasOffset = true;
            return true;
        }

        if (value.Value is DateTime dt)
        {
            if (dt.Kind == DateTimeKind.Unspecified)
            {
                result = new DateTimeOffset(dt, TimeSpan.Zero);
                hasOffset = false;
                return true;
            }

            result = new DateTimeOffset(dt);
            hasOffset = true;
            return true;
        }

        if (value.Value is string text)
        {
            var hasExplicitZone = text.EndsWith("Z", StringComparison.OrdinalIgnoreCase)
                || HasIsoTimezoneOffset(text);
            if (hasExplicitZone
                && DateTimeOffset.TryParse(text, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out dto))
            {
                result = dto;
                hasOffset = true;
                return true;
            }

            if (!hasExplicitZone
                && DateTime.TryParse(text, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out dt))
            {
                result = new DateTimeOffset(DateTime.SpecifyKind(dt, DateTimeKind.Unspecified), TimeSpan.Zero);
                hasOffset = false;
                return true;
            }
        }

        result = default;
        hasOffset = false;
        return false;
    }

    private static bool HasIsoTimezoneOffset(string text)
    {
        var tIndex = text.IndexOf('T');
        if (tIndex < 0)
            tIndex = text.IndexOf('t');
        if (tIndex < 0)
            return false;

        for (var i = tIndex + 1; i < text.Length; i++)
        {
            if (text[i] == '+' || text[i] == '-')
                return true;
        }
        return false;
    }

    private static bool TryGetProperty(JObject obj, string key, out JToken? value) =>
        obj.TryGetValue(key, StringComparison.Ordinal, out value)
        || obj.TryGetValue(key, StringComparison.OrdinalIgnoreCase, out value);

    private void FinishCompletionOutsideLock(
        Timer? timerToDispose,
        int registrationToken,
        SocketResponse message,
        in AdmissionSettlement settlement)
    {
        // Complete all generation-specific timer, listener, channel-registry, and internal
        // admission bookkeeping BEFORE invoking public callbacks so a callback calling Resend()
        // or ClearMessageReceivedHandler() cannot corrupt or bypass this generation's settlement.
        DisposeTimer(timerToDispose);
        if (EventName != Constants.ChannelEventJoin)
            Channel.ReleasePush(this, registrationToken);
        NotifyAdmissionSettled(in settlement);
        NotifyMessageReceived(message);
    }
        
    /// <summary>
    /// Adds a listener to be notified when a message is received.
    /// </summary>
    /// <param name="handler"></param>
    public void AddMessageReceivedHandler(IRealtimePush<RealtimeChannel, SocketResponse>.MessageEventHandler handler) =>
        _messageEventHandlers.Add(handler);
        
    /// <summary>
    /// Removes a specified listener from messages received.
    /// </summary>
    /// <param name="handler"></param>
    public void RemoveMessageReceivedHandler(IRealtimePush<RealtimeChannel, SocketResponse>.MessageEventHandler handler) =>
        _messageEventHandlers.Remove(handler);
        
    /// <summary>
    /// Notifies all listeners that the socket has received a message
    /// </summary>
    /// <param name="messageResponse"></param>
    private void NotifyMessageReceived(SocketResponse messageResponse)
    {
        foreach (var handler in _messageEventHandlers.Snapshot)
            handler.Invoke(this, messageResponse);
    }
        
    /// <summary>
    /// Clears all of the listeners from receiving event state changes.
    /// </summary>
    public void ClearMessageReceivedHandler() =>
        _messageEventHandlers.Clear();

    private void HandleTimeoutElapsed(object sender, ElapsedEventArgs e) =>
        HandleTimeoutForGeneration(Volatile.Read(ref _sendGeneration));

    private void HandleTimeoutForGeneration(int expectedGeneration)
    {
        var isJoin = EventName == Constants.ChannelEventJoin;
        Timer? timerToDispose;
        SocketRequest? timedOutMessage;
        int registrationToken;
        AdmissionSettlement settlement;
        lock (_completionGate)
        {
            if (Volatile.Read(ref _sendGeneration) != expectedGeneration
                || _completed
                || (!isJoin && _terminated != 0))
                return;
            Interlocked.Increment(ref _sendGeneration);
            registrationToken = Volatile.Read(ref _channelRegistrationToken);
            _completed = true;
            if (!isJoin)
                _terminated = 1;
            _sendPhase = 0;
            _sendStartSession = null;
            _minPresenceDiffReceiveSequence = -1;
            _pendingPresenceDiff = null;
            timerToDispose = _timer;
            _timer = null;
            timedOutMessage = Message;
            DetachMessageHandlerLocked();
            settlement = ConsumeAdmissionSettlementLocked(response: null);
        }
        DisposeTimer(timerToDispose);
        if (timedOutMessage != null && _socket is RealtimeSocket timedOutSocket)
            timedOutSocket.RemoveBufferedRequest(timedOutMessage);
        if (!isJoin)
            Channel.ReleasePush(this, registrationToken);
        NotifyAdmissionSettled(in settlement);
        OnTimeout?.Invoke(this, EventArgs.Empty);
    }

    /// <summary>Stop a superseded request and detach its socket listener.</summary>
    public void Cancel()
    {
        var isJoin = EventName == Constants.ChannelEventJoin;
        Timer? timerToDispose;
        SocketRequest? cancelledMessage;
        int registrationToken;
        AdmissionSettlement settlement;
        lock (_completionGate)
        {
            Interlocked.Increment(ref _sendGeneration);
            registrationToken = Volatile.Read(ref _channelRegistrationToken);
            _completed = true;
            if (!isJoin)
                _terminated = 1;
            _sendPhase = 0;
            _sendStartSession = null;
            _minPresenceDiffReceiveSequence = -1;
            _pendingPresenceDiff = null;
            timerToDispose = _timer;
            _timer = null;
            cancelledMessage = Message;
            DetachMessageHandlerLocked();
            settlement = ConsumeAdmissionSettlementLocked(response: null);
        }
        DisposeTimer(timerToDispose);
        if (cancelledMessage != null && _socket is RealtimeSocket cancelledSocket)
            cancelledSocket.RemoveBufferedRequest(cancelledMessage);
        if (!isJoin)
            Channel.ReleasePush(this, registrationToken);
        NotifyAdmissionSettled(in settlement);
    }

    internal void Abort() => AbortInternal(expectedToken: 0, expectedGeneration: null);

    internal void AbortIfTokenMatches(int expectedToken) =>
        AbortInternal(expectedToken: expectedToken, expectedGeneration: null);

    internal void AbortIfGenerationMatches(int expectedGeneration) =>
        AbortInternal(expectedToken: 0, expectedGeneration: expectedGeneration);

    private void AbortInternal(int expectedToken, int? expectedGeneration)
    {
        var isJoin = EventName == Constants.ChannelEventJoin;
        var shouldNotify = false;
        Timer? timerToDispose;
        SocketRequest? abortedMessage;
        int registrationToken;
        AdmissionSettlement settlement;
        lock (_completionGate)
        {
            registrationToken = Volatile.Read(ref _channelRegistrationToken);
            if (!isJoin && expectedToken != 0 && registrationToken != expectedToken)
                return;
            if (expectedGeneration is { } gen && Volatile.Read(ref _sendGeneration) != gen)
                return;

            Interlocked.Increment(ref _sendGeneration);
            shouldNotify = !_completed && (isJoin || _terminated == 0);
            _completed = true;
            if (!isJoin)
                _terminated = 1;
            _sendPhase = 0;
            _sendStartSession = null;
            _minPresenceDiffReceiveSequence = -1;
            _pendingPresenceDiff = null;
            timerToDispose = _timer;
            _timer = null;
            abortedMessage = Message;
            DetachMessageHandlerLocked();
            settlement = ConsumeAdmissionSettlementLocked(response: null);
        }
        DisposeTimer(timerToDispose);
        if (abortedMessage != null && _socket is RealtimeSocket abortedSocket)
            abortedSocket.RemoveBufferedRequest(abortedMessage);
        if (!isJoin)
            Channel.ReleasePush(this, registrationToken);
        NotifyAdmissionSettled(in settlement);
        if (shouldNotify)
            OnCancelled?.Invoke(this, EventArgs.Empty);
    }
}

/// <summary>
/// Per-token RFC-8259 JSON reader that preserves exact integer (<see cref="long"/> / <see cref="BigInteger"/>)
/// and exact <see cref="decimal"/> precision independently for each numeric token, preserving arbitrary-precision
/// or out-of-range decimal lexemes (such as <c>1.00000000000000000000000000001</c>, <c>1e300</c>, or <c>1e-50</c>)
/// as verbatim <see cref="JRaw"/> tokens without lossy <see cref="double"/> rounding.
/// </summary>
internal struct PrecisionJsonReader
{
    private const int MaxDepth = 64;
    private readonly string _json;
    private int _pos;

    private PrecisionJsonReader(string json)
    {
        _json = json;
        _pos = 0;
    }

    public static bool TryParseJObject(string json, out JObject? result)
    {
        result = null;
        if (string.IsNullOrWhiteSpace(json))
            return false;

        var reader = new PrecisionJsonReader(json);
        reader.SkipWhitespace();
        if (!reader.TryReadValue(0, out var token))
            return false;
        reader.SkipWhitespace();
        if (reader._pos != json.Length)
            return false;

        result = token as JObject;
        return result != null;
    }

    public static bool TryParsePropertyJObject(string json, string propertyName, out JObject? result)
    {
        result = null;
        if (string.IsNullOrWhiteSpace(json))
            return false;

        var reader = new PrecisionJsonReader(json);
        reader.SkipWhitespace();
        if (!reader.TryConsume('{'))
            return false;

        var found = false;
        JObject? matched = null;
        reader.SkipWhitespace();
        if (!reader.TryConsume('}'))
        {
            while (true)
            {
                reader.SkipWhitespace();
                if (!reader.TryReadString(out var key))
                    return false;
                reader.SkipWhitespace();
                if (!reader.TryConsume(':'))
                    return false;
                reader.SkipWhitespace();

                if (string.Equals(key, propertyName, StringComparison.OrdinalIgnoreCase))
                {
                    if (!reader.TryReadValue(1, out var propToken))
                        return false;
                    if (propToken == null || propToken.Type == JTokenType.Null)
                    {
                        matched = null;
                        found = true;
                    }
                    else if (propToken is JObject obj)
                    {
                        matched = obj;
                        found = true;
                    }
                    else
                    {
                        return false;
                    }
                }
                else
                {
                    if (!reader.TrySkipValue(1))
                        return false;
                }

                reader.SkipWhitespace();
                if (reader.TryConsume(','))
                    continue;
                if (reader.TryConsume('}'))
                    break;
                return false;
            }
        }

        reader.SkipWhitespace();
        if (reader._pos != json.Length)
            return false;

        result = matched;
        return found;
    }

    private void SkipWhitespace()
    {
        while (_pos < _json.Length)
        {
            var c = _json[_pos];
            if (c == ' ' || c == '\t' || c == '\r' || c == '\n')
                _pos++;
            else
                break;
        }
    }

    private bool TryConsume(char expected)
    {
        if (_pos < _json.Length && _json[_pos] == expected)
        {
            _pos++;
            return true;
        }
        return false;
    }

    private bool TryReadValue(int depth, out JToken? token)
    {
        token = null;
        if (depth > MaxDepth || _pos >= _json.Length)
            return false;

        switch (_json[_pos])
        {
            case '{':
                return TryReadObject(depth, out token);
            case '[':
                return TryReadArray(depth, out token);
            case '"':
                if (!TryReadString(out var s))
                    return false;
                token = new JValue(s);
                return true;
            case 't':
                if (!TryConsumeLiteral("true"))
                    return false;
                token = new JValue(true);
                return true;
            case 'f':
                if (!TryConsumeLiteral("false"))
                    return false;
                token = new JValue(false);
                return true;
            case 'n':
                if (!TryConsumeLiteral("null"))
                    return false;
                token = JValue.CreateNull();
                return true;
            default:
                return TryReadNumber(out token);
        }
    }

    private bool TryReadObject(int depth, out JToken? token)
    {
        token = null;
        if (!TryConsume('{'))
            return false;

        var obj = new JObject();
        SkipWhitespace();
        if (TryConsume('}'))
        {
            token = obj;
            return true;
        }

        while (true)
        {
            SkipWhitespace();
            if (!TryReadString(out var key))
                return false;
            SkipWhitespace();
            if (!TryConsume(':'))
                return false;
            SkipWhitespace();
            if (!TryReadValue(depth + 1, out var value) || value == null)
                return false;

            obj[key!] = value;
            SkipWhitespace();
            if (TryConsume(','))
                continue;
            if (TryConsume('}'))
            {
                token = obj;
                return true;
            }
            return false;
        }
    }

    private bool TryReadArray(int depth, out JToken? token)
    {
        token = null;
        if (!TryConsume('['))
            return false;

        var arr = new JArray();
        SkipWhitespace();
        if (TryConsume(']'))
        {
            token = arr;
            return true;
        }

        while (true)
        {
            SkipWhitespace();
            if (!TryReadValue(depth + 1, out var item) || item == null)
                return false;
            arr.Add(item);
            SkipWhitespace();
            if (TryConsume(','))
                continue;
            if (TryConsume(']'))
            {
                token = arr;
                return true;
            }
            return false;
        }
    }

    private bool TrySkipValue(int depth)
    {
        if (depth > MaxDepth || _pos >= _json.Length)
            return false;

        switch (_json[_pos])
        {
            case '{':
                _pos++;
                SkipWhitespace();
                if (TryConsume('}'))
                    return true;
                while (true)
                {
                    SkipWhitespace();
                    if (!TryReadString(out _))
                        return false;
                    SkipWhitespace();
                    if (!TryConsume(':'))
                        return false;
                    SkipWhitespace();
                    if (!TrySkipValue(depth + 1))
                        return false;
                    SkipWhitespace();
                    if (TryConsume(','))
                        continue;
                    return TryConsume('}');
                }
            case '[':
                _pos++;
                SkipWhitespace();
                if (TryConsume(']'))
                    return true;
                while (true)
                {
                    SkipWhitespace();
                    if (!TrySkipValue(depth + 1))
                        return false;
                    SkipWhitespace();
                    if (TryConsume(','))
                        continue;
                    return TryConsume(']');
                }
            case '"':
                return TryReadString(out _);
            case 't':
                return TryConsumeLiteral("true");
            case 'f':
                return TryConsumeLiteral("false");
            case 'n':
                return TryConsumeLiteral("null");
            default:
                return TryScanNumber(out _, out _, out _, out _);
        }
    }

    private bool TryConsumeLiteral(string literal)
    {
        if (_pos + literal.Length > _json.Length)
            return false;
        for (var i = 0; i < literal.Length; i++)
        {
            if (_json[_pos + i] != literal[i])
                return false;
        }
        _pos += literal.Length;
        return true;
    }

    private bool TryReadString(out string? value)
    {
        value = null;
        if (!TryConsume('"'))
            return false;

        var start = _pos;
        System.Text.StringBuilder? sb = null;
        while (_pos < _json.Length)
        {
            var c = _json[_pos++];
            if (c == '"')
            {
                value = sb != null ? sb.ToString() : _json.Substring(start, _pos - 1 - start);
                return true;
            }
            if (c < 0x20)
                return false;
            if (c == '\\')
            {
                if (sb == null)
                {
                    sb = new System.Text.StringBuilder();
                    if (_pos - 1 > start)
                        sb.Append(_json, start, _pos - 1 - start);
                }
                if (_pos >= _json.Length)
                    return false;
                var esc = _json[_pos++];
                switch (esc)
                {
                    case '"': sb.Append('"'); break;
                    case '\\': sb.Append('\\'); break;
                    case '/': sb.Append('/'); break;
                    case 'b': sb.Append('\b'); break;
                    case 'f': sb.Append('\f'); break;
                    case 'n': sb.Append('\n'); break;
                    case 'r': sb.Append('\r'); break;
                    case 't': sb.Append('\t'); break;
                    case 'u':
                        if (!TryReadHex4(out var codeUnit))
                            return false;
                        sb.Append(codeUnit);
                        break;
                    default:
                        return false;
                }
            }
            else if (sb != null)
            {
                sb.Append(c);
            }
        }
        return false;
    }

    private bool TryReadHex4(out char codeUnit)
    {
        codeUnit = '\0';
        if (_pos + 4 > _json.Length)
            return false;
        var acc = 0;
        for (var i = 0; i < 4; i++)
        {
            var c = _json[_pos++];
            int digit;
            if (c >= '0' && c <= '9') digit = c - '0';
            else if (c >= 'a' && c <= 'f') digit = 10 + (c - 'a');
            else if (c >= 'A' && c <= 'F') digit = 10 + (c - 'A');
            else return false;
            acc = (acc << 4) | digit;
        }
        codeUnit = (char)acc;
        return true;
    }

    private bool TryScanNumber(out int start, out int length, out bool hasDot, out bool hasExp)
    {
        start = _pos;
        length = 0;
        hasDot = false;
        hasExp = false;

        if (_pos < _json.Length && _json[_pos] == '-')
            _pos++;

        if (_pos >= _json.Length)
            return false;

        if (_json[_pos] == '0')
        {
            _pos++;
        }
        else if (_json[_pos] >= '1' && _json[_pos] <= '9')
        {
            _pos++;
            while (_pos < _json.Length && _json[_pos] >= '0' && _json[_pos] <= '9')
                _pos++;
        }
        else
        {
            return false;
        }

        if (_pos < _json.Length && _json[_pos] == '.')
        {
            hasDot = true;
            _pos++;
            if (_pos >= _json.Length || _json[_pos] < '0' || _json[_pos] > '9')
                return false;
            while (_pos < _json.Length && _json[_pos] >= '0' && _json[_pos] <= '9')
                _pos++;
        }

        if (_pos < _json.Length && (_json[_pos] == 'e' || _json[_pos] == 'E'))
        {
            hasExp = true;
            _pos++;
            if (_pos < _json.Length && (_json[_pos] == '+' || _json[_pos] == '-'))
                _pos++;
            if (_pos >= _json.Length || _json[_pos] < '0' || _json[_pos] > '9')
                return false;
            while (_pos < _json.Length && _json[_pos] >= '0' && _json[_pos] <= '9')
                _pos++;
        }

        length = _pos - start;
        return length > 0;
    }

    private bool TryReadNumber(out JToken? token)
    {
        token = null;
        if (!TryScanNumber(out var start, out var length, out var hasDot, out var hasExp))
            return false;

        var lexeme = _json.Substring(start, length);
        if (!hasDot && !hasExp)
        {
            if (long.TryParse(lexeme, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var int64Val))
            {
                token = new JValue(int64Val);
                return true;
            }
            if (BigInteger.TryParse(lexeme, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var bigIntVal))
            {
                token = new JValue(bigIntVal);
                return true;
            }
            return false;
        }

        if (decimal.TryParse(lexeme, NumberStyles.Float, CultureInfo.InvariantCulture, out var decVal)
            && IsDecimalExactMatch(lexeme, decVal))
        {
            token = new JValue(decVal);
            return true;
        }

        // Preserve exact arbitrary-precision decimal lexemes (e.g. >29-digit fractions like
        // 1.00000000000000000000000000001, huge exponents like 1e300, or tiny exponents like
        // 1e-50 / 1e-400) via JRaw instead of lossily rounding through IEEE-754 double.
        if (TryParseCanonicalDecimal(lexeme, out _, out _))
        {
            token = new JRaw(lexeme);
            return true;
        }

        return false;
    }

    private static bool IsDecimalExactMatch(string lexeme, decimal decVal) =>
        TryParseCanonicalDecimal(lexeme, out var rawCoeff, out var rawExp)
        && TryParseCanonicalDecimal(decVal.ToString(CultureInfo.InvariantCulture), out var decCoeff, out var decExp)
        && rawCoeff == decCoeff
        && rawExp == decExp;

    internal static bool TryParseCanonicalDecimal(string text, out BigInteger coeff, out int exp)
    {
        coeff = BigInteger.Zero;
        exp = 0;
        if (string.IsNullOrEmpty(text))
            return false;

        var i = 0;
        var negative = false;
        if (text[i] == '-')
        {
            negative = true;
            i++;
        }
        else if (text[i] == '+')
        {
            i++;
        }

        var digits = new System.Text.StringBuilder(text.Length);
        var seenDot = false;
        var fracDigits = 0;
        long parsedExp = 0;

        for (; i < text.Length; i++)
        {
            var c = text[i];
            if (c >= '0' && c <= '9')
            {
                if (digits.Length > 0 || c != '0')
                    digits.Append(c);
                if (seenDot)
                    fracDigits++;
            }
            else if (c == '.' && !seenDot)
            {
                seenDot = true;
            }
            else if (c == 'e' || c == 'E')
            {
                if (!long.TryParse(text.Substring(i + 1), NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out parsedExp))
                    return false;
                break;
            }
            else
            {
                return false;
            }
        }

        if (digits.Length == 0)
        {
            coeff = BigInteger.Zero;
            exp = 0;
            return true;
        }

        var trailingZeros = 0;
        while (digits.Length > 1 && digits[digits.Length - 1] == '0')
        {
            digits.Length--;
            trailingZeros++;
        }

        var totalExp = (BigInteger)parsedExp - fracDigits + trailingZeros;
        if (totalExp < int.MinValue || totalExp > int.MaxValue)
            return false;

        if (!BigInteger.TryParse(digits.ToString(), NumberStyles.None, CultureInfo.InvariantCulture, out var parsedCoeff))
            return false;

        coeff = negative ? BigInteger.Negate(parsedCoeff) : parsedCoeff;
        exp = (int)totalExp;
        return true;
    }
}
}

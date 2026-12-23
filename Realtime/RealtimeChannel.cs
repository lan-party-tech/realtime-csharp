using System;
using System.Collections.Generic;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using System.Timers;
using Newtonsoft.Json;
using Newtonsoft.Json.Linq;
using Supabase.Realtime.Broadcast;
using Supabase.Realtime.Channel;
using Supabase.Realtime.Exceptions;
using Supabase.Realtime.Interfaces;
using Supabase.Realtime.Models;
using Supabase.Realtime.PostgresChanges;
using Supabase.Realtime.Presence;
using Supabase.Realtime.Socket;
using Supabase.Realtime.Socket.Responses;
using static Supabase.Realtime.Constants;
using static Supabase.Realtime.PostgresChanges.PostgresChangesOptions;
using static Supabase.Realtime.Interfaces.IRealtimeChannel;
using Timer = System.Timers.Timer;

// ReSharper disable InvalidXmlDocComment

[assembly: InternalsVisibleTo("RealtimeTests")]
namespace Supabase.Realtime
{
/// <summary>
/// Class representation of a channel subscription
/// </summary>
public class RealtimeChannel : IRealtimeChannel
{
    /// <summary>
    /// As to whether this Channel is Closed
    /// </summary>
    public bool IsClosed => State == ChannelState.Closed;

    /// <summary>
    /// As to if this Channel has Errored
    /// </summary>
    public bool IsErrored => State == ChannelState.Errored;

    /// <summary>
    /// As to if this Channel is currently Joined
    /// </summary>
    public bool IsJoined => State == ChannelState.Joined;

    /// <summary>
    /// As to if this Channel is currently Joining
    /// </summary>
    public bool IsJoining => State == ChannelState.Joining;

    /// <summary>
    /// As to if this channel is currently leaving
    /// </summary>
    public bool IsLeaving => State == ChannelState.Leaving;

    /// <summary>
    /// The channel's topic (identifier)
    /// </summary>
    public string Topic { get; }

    /// <summary>
    /// The Channel's current state.
    /// </summary>
    public ChannelState State { get; private set; } = ChannelState.Closed;

    /// <summary>
    /// Options passed to this channel instance.
    /// </summary>
    public ChannelOptions Options { get; }

    /// <summary>
    /// The saved Broadcast Options, set in <see cref="Register{TBroadcastResponse}(bool, bool)"/>
    /// </summary>
    public BroadcastOptions? BroadcastOptions { get; private set; } = new();

    /// <summary>
    /// The saved Presence Options, set in <see cref="Register{TPresenceResponse}(string)"/>
    /// </summary>
    public PresenceOptions? PresenceOptions { get; private set; } = new(string.Empty);

    /// <summary>
    /// The saved Postgres Changes Options, set in <see cref="Register(PostgresChanges.PostgresChangesOptions)"/>
    /// </summary>
    public List<PostgresChangesOptions> PostgresChangesOptions { get; } = new();

    /// <summary>
    /// Flag stating whether a channel has been joined once or not.
    /// </summary>
    public bool HasJoinedOnce { get; private set; }

    /// <summary>
    /// Flag stating if a channel is currently subscribed.
    /// </summary>
    public bool IsSubscribed;

    /// <summary>
    /// Returns the <see cref="IRealtimeBroadcast"/> instance.
    /// </summary>
    /// <returns></returns>
    public IRealtimeBroadcast? Broadcast() => _broadcast;

    /// <summary>
    /// Returns a typed <see cref="RealtimeBroadcast{TBroadcastModel}" /> instance.
    /// </summary>
    /// <typeparam name="TBroadcastModel"></typeparam>
    /// <returns></returns>
    public RealtimeBroadcast<TBroadcastModel>? Broadcast<TBroadcastModel>() where TBroadcastModel : BaseBroadcast =>
        _broadcast != null ? (RealtimeBroadcast<TBroadcastModel>)_broadcast : default;

    /// <summary>
    /// Returns the <see cref="IRealtimePresence"/> instance.
    /// </summary>
    /// <returns></returns>
    public IRealtimePresence? Presence() => _presence;

    /// <summary>
    /// Returns a typed <see cref="RealtimePresence{T}"/> instance.
    /// </summary>
    /// <typeparam name="TPresenceModel">Model representing a Presence payload</typeparam>
    /// <returns></returns>
    public RealtimePresence<TPresenceModel>? Presence<TPresenceModel>() where TPresenceModel : BasePresence =>
        _presence != null ? (RealtimePresence<TPresenceModel>)_presence : default;

    /// <summary>
    /// The initial request to join a channel (repeated on channel disconnect)
    /// </summary>
    internal Push? JoinPush;

    internal Push? LastPush;

    // Event handlers that pass events to typed instances for broadcast and presence.
    internal delegate void BroadcastEventHandler(IRealtimeChannel sender, SocketResponse response);

    internal delegate void PresenceDiffHandler(IRealtimeChannel sender, SocketResponse response);

    internal delegate void PresenceSyncHandler(IRealtimeChannel sender, SocketResponse response);

    internal BroadcastEventHandler? BroadcastHandler;
    internal PresenceDiffHandler? PresenceDiff;
    internal PresenceSyncHandler? PresenceSync;

    /// <summary>
    /// Buffer of Pushes held because of Socket availability
    /// </summary>
    private readonly List<Push> _buffer = new();
    private readonly List<Push> _inflightPushes = new();
    private readonly Queue<PendingSend> _pendingSends = new();
    private bool _drainingPendingSends;

    private readonly struct PendingSend
    {
        public readonly TrackedPush Item;
        public readonly int Attempt;
        public readonly int? ExpectedGeneration;

        public PendingSend(TrackedPush item, int attempt, int? expectedGeneration = null)
        {
            Item = item;
            Attempt = attempt;
            ExpectedGeneration = expectedGeneration;
        }
    }

    internal readonly IRealtimeSocket Socket;
    private IRealtimePresence? _presence;
    private IRealtimeBroadcast? _broadcast;
    private RealtimeException? _exception;

    private readonly HandlerList<StateChangedHandler> _stateChangedHandlers = new();
    private readonly HandlerList<MessageReceivedHandler> _messageReceivedHandlers = new();
    private readonly HandlerList<ErrorEventHandler> _errorEventHandlers = new();

    internal bool UsesRawBroadcastOnly =>
        _broadcast is { UsesRawBroadcastOnly: true }
        && _messageReceivedHandlers.Snapshot.Length == 0;

    internal bool IsDisposed => Volatile.Read(ref _disposed) != 0;

    internal bool IsJoinPushCurrent(Push push) =>
        Volatile.Read(ref _disposed) == 0 && ReferenceEquals(Volatile.Read(ref JoinPush), push);

    internal bool IsAttemptCurrent(int attempt) =>
        Volatile.Read(ref _disposed) == 0 && Volatile.Read(ref _joinAttempt) == attempt;

    private sealed class TransmittedSessionEntry
    {
        public readonly string JoinRef;
        public readonly RealtimeSocket.TransportSession Session;

        public TransmittedSessionEntry(string joinRef, RealtimeSocket.TransportSession session)
        {
            JoinRef = joinRef;
            Session = session;
        }
    }

    internal sealed class SubscriptionLease
    {
        public readonly RealtimeChannel Channel;
        public readonly int Attempt;
        public readonly string? JoinRef;
        public readonly RealtimeSocket.TransportSession? Session;

        public SubscriptionLease(
            RealtimeChannel channel,
            int attempt,
            string? joinRef,
            RealtimeSocket.TransportSession? session)
        {
            Channel = channel;
            Attempt = attempt;
            JoinRef = joinRef;
            Session = session;
        }
    }

    private SubscriptionLease CreateSubscriptionLeaseLocked(int attempt, RealtimeSocket.TransportSession? preferredSession)
    {
        var session = preferredSession
            ?? Volatile.Read(ref _activeJoinSession)?.Session
            ?? (Socket is RealtimeSocket rtSocket ? rtSocket.ActiveSession : null);
        return new SubscriptionLease(this, attempt, JoinPush?.Ref, session);
    }

    /// <summary>
    /// Returns the opaque subscription lease token for the currently active joined attempt,
    /// or <see langword="null"/> when the channel is not currently joined.
    /// </summary>
    public object? CurrentSubscriptionToken => Volatile.Read(ref _currentSubscriptionLease);

    internal int CurrentJoinAttempt => Volatile.Read(ref _joinAttempt);

    internal int GetSubscriptionAttempt(object? subscriptionToken) =>
        subscriptionToken is SubscriptionLease lease ? lease.Attempt : Volatile.Read(ref _joinAttempt);

    internal bool IsConfirmedPresenceSubscriptionCurrent(object? subscriptionToken, int joinAttempt)
    {
        if (Volatile.Read(ref _disposed) != 0 || !IsJoined)
            return false;

        if (Volatile.Read(ref _joinAttempt) != joinAttempt)
            return false;

        return IsSubscriptionTokenCurrent(subscriptionToken);
    }

    /// <summary>
    /// Returns true if <paramref name="subscriptionToken"/> belongs to this channel's currently
    /// active joined subscription attempt and live transport session.
    /// </summary>
    public bool IsSubscriptionTokenCurrent(object? subscriptionToken)
    {
        if (Volatile.Read(ref _disposed) != 0 || !IsJoined)
            return false;

        var currentLease = Volatile.Read(ref _currentSubscriptionLease);
        if (subscriptionToken is SubscriptionLease lease)
        {
            if (!ReferenceEquals(lease.Channel, this)
                || !ReferenceEquals(lease, currentLease)
                || Volatile.Read(ref _joinAttempt) != lease.Attempt)
                return false;

            if (lease.Session != null)
            {
                if (!lease.Session.Active)
                    return false;
                if (Socket is RealtimeSocket rtSocket && !ReferenceEquals(lease.Session, rtSocket.ActiveSession))
                    return false;
            }

            return true;
        }

        if (subscriptionToken != null || currentLease != null)
            return false;

        return Socket is not RealtimeSocket activeRt || activeRt.ActiveSession == null || activeRt.ActiveSession.Active;
    }

    /// <summary>
    /// Returns true if <paramref name="presenceToken"/> belongs to this channel's current join attempt
    /// and live transport session, allowing initial <c>presence_state</c> snapshots delivered while
    /// <see cref="ChannelState.Joining"/> to still apply after the same attempt transitions to <see cref="ChannelState.Joined"/>.
    /// </summary>
    public bool IsPresenceTokenCurrent(object? presenceToken)
    {
        if (Volatile.Read(ref _disposed) != 0 || (!IsJoined && !IsJoining))
            return false;

        if (presenceToken is SubscriptionLease lease)
        {
            if (!ReferenceEquals(lease.Channel, this) || Volatile.Read(ref _joinAttempt) != lease.Attempt)
                return false;

            if (lease.Session != null)
            {
                if (!lease.Session.Active)
                    return false;
                if (Socket is RealtimeSocket rtSocket && !ReferenceEquals(lease.Session, rtSocket.ActiveSession))
                    return false;
            }

            return true;
        }

        if (presenceToken != null || Volatile.Read(ref _currentSubscriptionLease) != null)
            return false;

        return Socket is not RealtimeSocket activeRt || activeRt.ActiveSession == null || activeRt.ActiveSession.Active;
    }

    /// <summary>
    /// Atomically validates <paramref name="presenceToken"/> and commits a parsed presence update
    /// under <see cref="_lifecycleLock"/> so a retired frame that paused during JSON deserialization
    /// cannot overwrite the current join attempt's roster, and initial state readiness is recorded
    /// only after the full <c>presence_state</c> snapshot actually commits.
    /// </summary>
    internal bool TryCommitPresenceState(object? presenceToken, bool isFullState, Action applyLocked)
    {
        lock (_lifecycleLock)
        {
            if (!IsPresenceTokenCurrent(presenceToken))
                return false;

            if (!isFullState && _initialPresenceStateAttempt != _joinAttempt)
                return false;

            applyLocked();
            if (isFullState)
                _initialPresenceStateAttempt = _joinAttempt;
            return true;
        }
    }

    private SubscriptionLease ResolvePresenceLeaseLocked(int attempt, RealtimeSocket.TransportSession? receiveSession)
    {
        var joinedLease = Volatile.Read(ref _currentSubscriptionLease);
        if (joinedLease != null
            && joinedLease.Attempt == attempt
            && (receiveSession == null || joinedLease.Session == null || ReferenceEquals(joinedLease.Session, receiveSession)))
            return joinedLease;

        var session = receiveSession
            ?? Volatile.Read(ref _activeJoinSession)?.Session
            ?? (Socket is RealtimeSocket rtSocket ? rtSocket.ActiveSession : null);
        return new SubscriptionLease(this, attempt, JoinPush?.Ref, session);
    }

    private bool IsCurrentLeaseTransportActive()
    {
        var lease = Volatile.Read(ref _currentSubscriptionLease);
        if (lease?.Session is { } session)
        {
            if (!session.Active)
                return false;
            if (Socket is RealtimeSocket rtSocket && !ReferenceEquals(session, rtSocket.ActiveSession))
                return false;
        }
        return true;
    }

    private bool IsBroadcastLeaseValid(SubscriptionLease? lease, RealtimeSocket.TransportSession? receiveSession)
    {
        if (lease != null)
        {
            if (!IsSubscriptionTokenCurrent(lease))
                return false;
            return receiveSession == null || lease.Session == null || ReferenceEquals(lease.Session, receiveSession);
        }

        return receiveSession == null;
    }

    internal void RecordTransmittedJoinRef(string joinRef)
    {
        lock (JoinRefSyncLock)
        {
            Volatile.Write(ref _transmittedJoinRef, joinRef);
            ClearInFlightJoinWriteLocked(joinRef);
            if (Socket is RealtimeSocket rtSocket)
                rtSocket.RecordActiveTopicJoinRef(Topic, joinRef);
        }
    }

    internal void RecordTransmittedSession(string joinRef, RealtimeSocket.TransportSession session)
    {
        lock (JoinRefSyncLock)
            Volatile.Write(ref _transmittedSessionEntry, new TransmittedSessionEntry(joinRef, session));
    }

    internal void RecordJoinSendStarting(string joinRef, RealtimeSocket.TransportSession session)
    {
        lock (JoinRefSyncLock)
        {
            var entry = new TransmittedSessionEntry(joinRef, session);
            Volatile.Write(ref _activeJoinSession, entry);
            Volatile.Write(ref _inFlightJoinWrite, entry);
        }
    }

    internal void ClearInFlightJoinWrite(string joinRef)
    {
        lock (JoinRefSyncLock)
            ClearInFlightJoinWriteLocked(joinRef);
    }

    private void ClearInFlightJoinWriteLocked(string joinRef)
    {
        var current = Volatile.Read(ref _inFlightJoinWrite);
        if (current != null && string.Equals(current.JoinRef, joinRef, StringComparison.Ordinal))
            Volatile.Write(ref _inFlightJoinWrite, null);
    }

    private bool IsMessageFromCurrentTransportSession(SocketResponse message)
    {
        if (Socket is RealtimeSocket rtSocket
            && !rtSocket.IsReceiveSessionCurrent(message.ReceiveSession, message.ReceiveGeneration))
            return false;

        if (message.ReceiveSession != null)
        {
            if (!message.ReceiveSession.Active)
                return false;

            var currentJoinRef = JoinPush?.Ref;
            if (currentJoinRef != null)
            {
                var joinSession = Volatile.Read(ref _activeJoinSession);
                if (joinSession != null
                    && string.Equals(joinSession.JoinRef, currentJoinRef, StringComparison.Ordinal)
                    && !ReferenceEquals(joinSession.Session, message.ReceiveSession))
                    return false;
            }
        }

        return true;
    }

    private void ClearTrackedJoinRef(string? joinRef)
    {
        if (joinRef == null)
            return;

        // Clear the socket reservation FIRST under _transportStateLock so a concurrent
        // SendAsync completion cannot observe the reservation still present and restore
        // _transmittedJoinRef via OnTransmitted after we clear the channel cache.
        if (Socket is RealtimeSocket rtSocket)
            rtSocket.ClearActiveTopicJoinRef(Topic, joinRef);
        ClearTransmittedJoinRefIfMatching(joinRef);
    }

    private void ClearTransmittedJoinRefIfMatching(string? joinRef)
    {
        if (joinRef == null)
            return;

        lock (JoinRefSyncLock)
        {
            var current = Volatile.Read(ref _transmittedJoinRef);
            if (current != null && string.Equals(current, joinRef, StringComparison.Ordinal))
                Volatile.Write(ref _transmittedJoinRef, null);

            var currentSession = Volatile.Read(ref _transmittedSessionEntry);
            if (currentSession != null && string.Equals(currentSession.JoinRef, joinRef, StringComparison.Ordinal))
                Volatile.Write(ref _transmittedSessionEntry, null);
        }
    }

    private static bool MatchesAnyRetiringRef(
        string? current,
        string? candidate1,
        string? candidate2,
        string? candidate3,
        string? candidate4)
    {
        if (string.IsNullOrEmpty(current))
            return false;

        return (!string.IsNullOrEmpty(candidate1) && string.Equals(current, candidate1, StringComparison.Ordinal))
            || (!string.IsNullOrEmpty(candidate2) && string.Equals(current, candidate2, StringComparison.Ordinal))
            || (!string.IsNullOrEmpty(candidate3) && string.Equals(current, candidate3, StringComparison.Ordinal))
            || (!string.IsNullOrEmpty(candidate4) && string.Equals(current, candidate4, StringComparison.Ordinal));
    }

    private string? ConsumeTransmittedJoinRefIfMatching(
        string? candidate1,
        string? candidate2 = null,
        string? candidate3 = null,
        string? candidate4 = null)
    {
        if (string.IsNullOrEmpty(candidate1)
            && string.IsNullOrEmpty(candidate2)
            && string.IsNullOrEmpty(candidate3)
            && string.IsNullOrEmpty(candidate4))
            return null;

        lock (JoinRefSyncLock)
        {
            var current = Volatile.Read(ref _transmittedJoinRef);
            if (!MatchesAnyRetiringRef(current, candidate1, candidate2, candidate3, candidate4))
                return null;

            Volatile.Write(ref _transmittedJoinRef, null);
            var currentSession = Volatile.Read(ref _transmittedSessionEntry);
            if (currentSession != null && string.Equals(currentSession.JoinRef, current, StringComparison.Ordinal))
                Volatile.Write(ref _transmittedSessionEntry, null);
            return current;
        }
    }

    internal Action? AfterReadingTransmittedRefInSnapshotForTest { get; set; }

    private void CaptureRetiringJoinRefsLocked(
        Push? joinPush,
        out string? priorTransmittedRef,
        out string? inFlightJoinRef,
        out string? retiringJoinPushRef,
        out string? retiringQueuedRef,
        out string? leaveJoinRef,
        out RealtimeSocket.TransportSession? expectedSession)
    {
        // Hold the socket's transport-state lock while snapshotting transmitted + in-flight refs
        // so an in-flight SendAsync completion cannot transition _inFlightJoinWrite -> _transmittedJoinRef
        // between the two reads and escape the retiring leave resolver.
        lock (JoinRefSyncLock)
        {
            var transmittedEntry = Volatile.Read(ref _transmittedSessionEntry);
            if (transmittedEntry != null && !IsSessionLive(transmittedEntry.Session))
            {
                var currentRef = Volatile.Read(ref _transmittedJoinRef);
                if (currentRef != null && string.Equals(currentRef, transmittedEntry.JoinRef, StringComparison.Ordinal))
                    Volatile.Write(ref _transmittedJoinRef, null);
                Volatile.Write(ref _transmittedSessionEntry, null);
            }

            priorTransmittedRef = Volatile.Read(ref _transmittedJoinRef);
            AfterReadingTransmittedRefInSnapshotForTest?.Invoke();
            var inFlight = Volatile.Read(ref _inFlightJoinWrite);
            inFlightJoinRef = inFlight != null && IsSessionLive(inFlight.Session) ? inFlight.JoinRef : null;
            retiringJoinPushRef = joinPush?.Ref;
            retiringQueuedRef = _lastQueuedJoinRef;
            leaveJoinRef = inFlightJoinRef ?? priorTransmittedRef ?? retiringJoinPushRef ?? retiringQueuedRef;
            expectedSession = ResolveExpectedSession(priorTransmittedRef, inFlightJoinRef, retiringJoinPushRef, retiringQueuedRef);
            Volatile.Write(ref _activeJoinSession, null);
            _lastQueuedJoinRef = null;
        }
    }

    private bool IsSessionLive(RealtimeSocket.TransportSession? session) =>
        session != null
        && session.Active
        && (Socket is not RealtimeSocket rtSocket || ReferenceEquals(session, rtSocket.ActiveSession));

    private string? GetLiveFallbackTransmittedJoinRef()
    {
        if (Socket is not RealtimeSocket)
            return Volatile.Read(ref _transmittedJoinRef);

        lock (JoinRefSyncLock)
        {
            var entry = Volatile.Read(ref _transmittedSessionEntry);
            var cached = Volatile.Read(ref _transmittedJoinRef);
            if (cached != null
                && entry != null
                && string.Equals(entry.JoinRef, cached, StringComparison.Ordinal)
                && IsSessionLive(entry.Session))
                return cached;
            return null;
        }
    }

    private RealtimeSocket.TransportSession? ResolveExpectedSession(
        string? priorTransmittedRef,
        string? inFlightJoinRef,
        string? retiringJoinPushRef,
        string? retiringQueuedRef)
    {
        // Prefer the live in-flight write session first so a retired _transmittedSessionEntry
        // from a prior transport cannot cause PushLivePair to drop teardown for a live rejoin.
        var inFlight = Volatile.Read(ref _inFlightJoinWrite);
        if (inFlight != null
            && IsSessionLive(inFlight.Session)
            && MatchesAnyRetiringRef(inFlight.JoinRef, priorTransmittedRef, inFlightJoinRef, retiringJoinPushRef, retiringQueuedRef))
            return inFlight.Session;

        var activeJoin = Volatile.Read(ref _activeJoinSession);
        if (activeJoin != null
            && IsSessionLive(activeJoin.Session)
            && MatchesAnyRetiringRef(activeJoin.JoinRef, priorTransmittedRef, inFlightJoinRef, retiringJoinPushRef, retiringQueuedRef))
            return activeJoin.Session;

        var entry = Volatile.Read(ref _transmittedSessionEntry);
        if (entry != null
            && IsSessionLive(entry.Session)
            && (MatchesAnyRetiringRef(entry.JoinRef, priorTransmittedRef, inFlightJoinRef, retiringJoinPushRef, retiringQueuedRef)
                || (priorTransmittedRef == null && inFlightJoinRef == null && retiringJoinPushRef == null && retiringQueuedRef == null)))
            return entry.Session;

        var currentSession = Socket is RealtimeSocket rtSocket ? rtSocket.ActiveSession : null;
        return IsSessionLive(currentSession) ? currentSession : null;
    }

    private bool PushLeaveRequests(
        RealtimeSocket.TransportSession? expectedSession,
        SocketRequest? finalBroadcast,
        SocketRequest leaveRequest,
        string? priorTransmittedRef,
        string? inFlightJoinRef,
        string? retiringJoinPushRef,
        string? retiringQueuedRef)
    {
        if (Socket is RealtimeSocket realtimeSocket)
        {
            if (finalBroadcast != null)
                finalBroadcast.ExpectedSession = expectedSession;
            leaveRequest.ExpectedSession = expectedSession;
            if (realtimeSocket.PushLivePair(finalBroadcast, leaveRequest))
                return finalBroadcast != null;

            ClearTransmittedJoinRefIfMatching(priorTransmittedRef);
            ClearTransmittedJoinRefIfMatching(inFlightJoinRef);
            ClearTransmittedJoinRefIfMatching(retiringJoinPushRef);
            ClearTransmittedJoinRefIfMatching(retiringQueuedRef);
            return false;
        }

        if (Socket.IsConnected)
        {
            if (finalBroadcast != null)
                Socket.Push(finalBroadcast);
            Socket.Push(leaveRequest);
            return finalBroadcast != null;
        }

        ClearTransmittedJoinRefIfMatching(priorTransmittedRef);
        ClearTransmittedJoinRefIfMatching(inFlightJoinRef);
        ClearTransmittedJoinRefIfMatching(retiringJoinPushRef);
        ClearTransmittedJoinRefIfMatching(retiringQueuedRef);
        return false;
    }

    internal int LeaveBarrierCloseGraceMs { get; set; } = 150;

    private bool CanPush => IsJoined && Socket.IsConnected && IsCurrentLeaseTransportActive();
    private bool _hasJoinedOnce;
    private readonly object _lifecycleLock = new();
    private readonly object _fallbackJoinRefLock = new();
    private object JoinRefSyncLock => Socket is RealtimeSocket rtSocket ? rtSocket.TransportStateLock : _fallbackJoinRefLock;
    private readonly Timer _rejoinTimer;
    private bool _retryEnabled;
    private bool _subscriptionRequested;
    private int _initialPresenceStateAttempt = -1;
    private bool _joinReplyAcknowledged;
    private int _joinAttempt;
    private string? _lastQueuedJoinRef;
    private string? _transmittedJoinRef;
    private TransmittedSessionEntry? _transmittedSessionEntry;
    private TransmittedSessionEntry? _activeJoinSession;
    // Preserved across ReserveJoinAttemptLocked so a subsequent Rejoin() cannot erase the join ref
    // of a prior join currently blocked inside SendAsync before its write finishes or fails.
    private TransmittedSessionEntry? _inFlightJoinWrite;
    private SubscriptionLease? _currentSubscriptionLease;
    private string? _leaveBarrierJoinRef;
    private string? _leaveBarrierReplyRef;
    private int _leaveBarrierTimeoutMs;
    private CancellationTokenSource? _leaveBarrierGraceCts;
    private Func<bool>? _joinedBroadcastGuard;
    private readonly List<TaskCompletionSource<IRealtimeChannel>> _pendingSubscribes = new();
    private readonly Dictionary<Push, int> _trackedPushTokens = new();
    private int _pushRegistrationSeq;
    private int _disposed;

    private List<Binding> _bindings = new();

    /// <summary>
    /// Initializes a Channel - must call `Subscribe()` to receive events.
    /// </summary>
    public RealtimeChannel(IRealtimeSocket socket, string channelName, ChannelOptions options)
    {
        Topic = channelName;
        Options = options;
        Options.Parameters ??= new Dictionary<string, string>();

        Socket = socket;
        Socket.AddStateChangedHandler(HandleSocketStateChanged);

        _rejoinTimer = new Timer(options.ClientOptions.Timeout.TotalMilliseconds);
        _rejoinTimer.Elapsed += HandleRejoinTimerElapsed;
        _rejoinTimer.AutoReset = true;
    }

    /// <summary>
    /// Handles socket state changes, specifically when a socket reconnects this channel (if previously subscribed)
    /// should also rejoin.
    /// </summary>
    /// <param name="_"></param>
    /// <param name="state"></param>
    private void HandleSocketStateChanged(IRealtimeSocket _, SocketState state)
    {
        if (Volatile.Read(ref _disposed) != 0) return;
        if (state == SocketState.Reconnect)
        {
            SendJoin(DefaultTimeout, requireSubscriptionRequested: true);
        }
        else if (state == SocketState.Close || state == SocketState.Error)
        {
            lock (JoinRefSyncLock)
            {
                Volatile.Write(ref _transmittedJoinRef, null);
                Volatile.Write(ref _transmittedSessionEntry, null);
                var inFlight = Volatile.Read(ref _inFlightJoinWrite);
                if (inFlight != null && !inFlight.Session.Active)
                    Volatile.Write(ref _inFlightJoinWrite, null);
            }
            NotifyErrorOccurred(new RealtimeException("Realtime socket disconnected."), requireSubscriptionRequested: true);
        }
    }

    /// <summary>
    /// Registers a <see cref="RealtimeBroadcast{TBroadcastModel}"/> instance - allowing broadcast responses to be parsed.
    /// </summary>
    /// <typeparam name="TBroadcastResponse"></typeparam>
    /// <param name="broadcastSelf">enables client to receive message it has broadcast</param>
    /// <param name="broadcastAck">instructs server to acknowledge that broadcast message was received</param>
    /// <returns></returns>
    /// <exception cref="InvalidOperationException"></exception>
    public RealtimeBroadcast<TBroadcastResponse> Register<TBroadcastResponse>(bool broadcastSelf = false,
        bool broadcastAck = false) where TBroadcastResponse : BaseBroadcast
    {
        if (_broadcast != null)
            throw new InvalidOperationException(
                "Register can only be called with broadcast options for a channel once.");

        BroadcastOptions = new BroadcastOptions(broadcastSelf, broadcastAck);

        var instance =
            new RealtimeBroadcast<TBroadcastResponse>(this, BroadcastOptions, Options.SerializerSettings);
        _broadcast = instance;

        BroadcastHandler = (_, response) => _broadcast.TriggerReceived(response);

        return instance;
    }

    /// <summary>
    /// Registers a <see cref="RealtimePresence{TPresenceResponse}"/> instance - allowing presence responses to be parsed and state to be tracked.
    /// </summary>
    /// <typeparam name="TPresenceResponse">The model representing a presence payload.</typeparam>
    /// <param name="presenceKey">used to track presence payload across clients</param>
    /// <returns></returns>
    /// <exception cref="InvalidOperationException">Thrown if called multiple times.</exception>
    public RealtimePresence<TPresenceResponse> Register<TPresenceResponse>(string presenceKey)
        where TPresenceResponse : BasePresence
    {
        if (_presence != null)
            throw new InvalidOperationException(
                "Register can only be called with presence options for a channel once.");

        PresenceOptions = new PresenceOptions(presenceKey) { Enabled = true };
        var instance = new RealtimePresence<TPresenceResponse>(this, PresenceOptions, Options.SerializerSettings);
        _presence = instance;

        PresenceSync = (_, response) => _presence.TriggerSync(response);
        PresenceDiff = (_, response) => _presence.TriggerDiff(response);

        return instance;
    }

    /// <summary>
    /// Registers a state changed listener relative to this channel. Called when channel state changes.
    /// </summary>
    /// <param name="stateChangedHandler"></param>
    public void AddStateChangedHandler(StateChangedHandler stateChangedHandler) =>
        _stateChangedHandlers.Add(stateChangedHandler);

    /// <summary>
    /// Removes a channel state changed listener
    /// </summary>
    /// <param name="stateChangedHandler"></param>
    public void RemoveStateChangedHandler(StateChangedHandler stateChangedHandler) =>
        _stateChangedHandlers.Remove(stateChangedHandler);

    /// <summary>
    /// Clears all channel state changed listeners
    /// </summary>
    public void ClearStateChangedHandlers() =>
        _stateChangedHandlers.Clear();

    private Action<string>? _leaveBarrierClearedWaiter;

    private void ClearLeaveBarrierLocked()
    {
        var oldJoinRef = Volatile.Read(ref _leaveBarrierJoinRef);
        var oldLeaveRef = _leaveBarrierReplyRef;
        var oldWaiter = _leaveBarrierClearedWaiter;

        Volatile.Write(ref _leaveBarrierJoinRef, null);
        _leaveBarrierReplyRef = null;
        _leaveBarrierClearedWaiter = null;
        if (_leaveBarrierGraceCts != null)
        {
            try { _leaveBarrierGraceCts.Cancel(); }
            catch { /* Ignore races with disposal. */ }
            _leaveBarrierGraceCts.Dispose();
            _leaveBarrierGraceCts = null;
        }

        if (Socket is RealtimeSocket rtSocket)
        {
            if (oldJoinRef != null && oldWaiter != null)
                rtSocket.UnregisterTopicJoinRefCleared(Topic, oldJoinRef, oldWaiter);
            if (oldLeaveRef != null)
                rtSocket.RemovePendingLeave(Topic, oldLeaveRef);
        }
    }

    private TaskCompletionSource<IRealtimeChannel>[] DrainPendingSubscribesLocked()
    {
        if (_pendingSubscribes.Count == 0)
            return Array.Empty<TaskCompletionSource<IRealtimeChannel>>();
        var drained = _pendingSubscribes.ToArray();
        _pendingSubscribes.Clear();
        return drained;
    }

    private int TrackPushLocked(Push push, bool buffered)
    {
        var token = ++_pushRegistrationSeq;
        _trackedPushTokens[push] = token;
        if (buffered)
        {
            _inflightPushes.Remove(push);
            if (!_buffer.Contains(push))
                _buffer.Add(push);
        }
        else
        {
            _buffer.Remove(push);
            if (!_inflightPushes.Contains(push))
                _inflightPushes.Add(push);
        }

        push.SetChannelRegistrationToken(token);
        return token;
    }

    internal void ReleasePush(Push push, int expectedToken)
    {
        if (expectedToken == 0)
            return;

        lock (_lifecycleLock)
            ReleasePushLocked(push, expectedToken);
    }

    private void ReleasePushLocked(Push push, int expectedToken)
    {
        if (expectedToken == 0)
            return;
        if (!_trackedPushTokens.TryGetValue(push, out var currentToken) || currentToken != expectedToken)
            return;

        _trackedPushTokens.Remove(push);
        _inflightPushes.Remove(push);
        _buffer.Remove(push);
    }

    internal readonly struct TrackedPush
    {
        public readonly Push Push;
        public readonly int Token;

        public TrackedPush(Push push, int token)
        {
            Push = push;
            Token = token;
        }
    }

    private TrackedPush[] DrainBufferedPushesForSendLocked(int attempt)
    {
        if (_buffer.Count == 0)
            return Array.Empty<TrackedPush>();
        var drained = new TrackedPush[_buffer.Count];
        var guard = Volatile.Read(ref _joinedBroadcastGuard) ?? (() => IsAttemptCurrent(attempt) && IsJoined);
        for (var i = 0; i < _buffer.Count; i++)
        {
            var push = _buffer[i];
            BindPushGuard(push, guard);
            // Preserve the existing registration token across buffered -> inflight promotion so a
            // racing buffered timeout calling ReleasePush(push, oldToken) still cleans up the entry.
            if (!_trackedPushTokens.TryGetValue(push, out var token) || token == 0)
            {
                token = ++_pushRegistrationSeq;
                _trackedPushTokens[push] = token;
                push.SetChannelRegistrationToken(token);
            }
            if (!_inflightPushes.Contains(push))
                _inflightPushes.Add(push);
            var tracked = new TrackedPush(push, token);
            _pendingSends.Enqueue(new PendingSend(tracked, attempt));
            drained[i] = tracked;
        }
        _buffer.Clear();
        return drained;
    }

    private TrackedPush[] DrainAllOutstandingPushesLocked()
    {
        _pendingSends.Clear();
        var bufferedCount = _buffer.Count;
        var inflightCount = _inflightPushes.Count;
        if (bufferedCount == 0 && inflightCount == 0)
            return Array.Empty<TrackedPush>();

        var drained = new TrackedPush[bufferedCount + inflightCount];
        var index = 0;
        for (var i = 0; i < bufferedCount; i++)
        {
            var push = _buffer[i];
            _trackedPushTokens.TryGetValue(push, out var token);
            drained[index++] = new TrackedPush(push, token);
        }
        for (var i = 0; i < inflightCount; i++)
        {
            var push = _inflightPushes[i];
            _trackedPushTokens.TryGetValue(push, out var token);
            drained[index++] = new TrackedPush(push, token);
        }
        _buffer.Clear();
        _inflightPushes.Clear();
        _trackedPushTokens.Clear();
        return drained;
    }

    private void CompletePendingSubscribesSuccess(
        TaskCompletionSource<IRealtimeChannel>[] pending,
        TrackedPush[] bufferedPushes,
        int attempt)
    {
        // Drain promoted buffered pushes (and any immediately-following joined pushes) through
        // the single serialized FIFO queue so newer pushes cannot overtake promoted buffered ones.
        DrainPendingSends();

        foreach (var tsc in pending)
            tsc.TrySetResult(this);
    }

    internal void DrainPendingSends()
    {
        PendingSend next;
        lock (_lifecycleLock)
        {
            if (_drainingPendingSends || _pendingSends.Count == 0)
                return;
            _drainingPendingSends = true;
            next = _pendingSends.Dequeue();
        }

        try
        {
            while (true)
            {
                if (IsAttemptCurrent(next.Attempt) && IsJoined)
                {
                    if (next.ExpectedGeneration.HasValue)
                        next.Item.Push.SendRegisteredResend(next.Item.Token, next.ExpectedGeneration.Value);
                    else
                        next.Item.Push.SendIfTokenMatches(next.Item.Token);
                }
                else
                {
                    next.Item.Push.AbortIfTokenMatches(next.Item.Token);
                }

                lock (_lifecycleLock)
                {
                    if (_pendingSends.Count == 0)
                    {
                        _drainingPendingSends = false;
                        return;
                    }
                    next = _pendingSends.Dequeue();
                }
            }
        }
        catch
        {
            lock (_lifecycleLock)
                _drainingPendingSends = false;
            throw;
        }
    }

    private static void BindPushGuard(Push push, Func<bool> attemptGuard) =>
        push.ChannelAttemptGuard = attemptGuard;

    private static void CompletePendingSubscribesError(
        TaskCompletionSource<IRealtimeChannel>[] pending,
        RealtimeException error)
    {
        foreach (var tsc in pending)
            tsc.TrySetException(error);
    }

    /// <summary>
    /// Notifies registered listeners that a channel state has changed.
    /// </summary>
    /// <param name="state"></param>
    /// <param name="shouldRejoin"></param>
    /// <param name="requireSubscriptionRequested"></param>
    /// <param name="error"></param>
    /// <param name="expectedAttempt"></param>
    private bool NotifyStateChanged(
        ChannelState state,
        bool shouldRejoin = true,
        bool requireSubscriptionRequested = false,
        RealtimeException? error = null,
        int? expectedAttempt = null) =>
        NotifyStateChangedCore(
            state,
            shouldRejoin,
            requireSubscriptionRequested,
            error,
            expectedAttempt,
            captureErrorHandlers: false,
            out _,
            out _);

    private bool NotifyStateChangedCore(
        ChannelState state,
        bool shouldRejoin,
        bool requireSubscriptionRequested,
        RealtimeException? error,
        int? expectedAttempt,
        bool captureErrorHandlers,
        out ErrorEventHandler[] errorHandlers,
        out int committedAttempt)
    {
        Push? joinToCancel = null;
        StateChangedHandler[] stateHandlers;
        errorHandlers = Array.Empty<ErrorEventHandler>();
        committedAttempt = 0;
        TaskCompletionSource<IRealtimeChannel>[] pendingSubscribes = Array.Empty<TaskCompletionSource<IRealtimeChannel>>();
        TrackedPush[] bufferedPushes = Array.Empty<TrackedPush>();
        TrackedPush[] abortedPushes = Array.Empty<TrackedPush>();
        RealtimeException? failureError = null;
        int attempt;
        lock (_lifecycleLock)
        {
            if (_disposed != 0 && state != ChannelState.Leaving && state != ChannelState.Closed)
                return false;

            if (requireSubscriptionRequested && !_subscriptionRequested)
                return false;

            if (expectedAttempt.HasValue && _joinAttempt != expectedAttempt.Value)
                return false;

            if (error != null)
                _exception = error;

            State = state;

            // A PostgreSQL join is only complete after its system confirmation.
            // Keep the join deadline alive until then, including after its ACK.
            if (state != ChannelState.Joining)
            {
                joinToCancel = JoinPush;
                if (state == ChannelState.Errored || state == ChannelState.Leaving || state == ChannelState.Closed)
                {
                    IsSubscribed = false;
                    _joinAttempt++;
                    JoinPush = null;
                    _joinReplyAcknowledged = false;
                    ClearLeaveBarrierLocked();
                    Volatile.Write(ref _joinedBroadcastGuard, null);
                    Volatile.Write(ref _activeJoinSession, null);
                    Volatile.Write(ref _currentSubscriptionLease, null);
                    pendingSubscribes = DrainPendingSubscribesLocked();
                    abortedPushes = DrainAllOutstandingPushesLocked();
                    failureError = _exception ?? new RealtimeException("Channel closed before subscribing.");
                }
            }

            if (state == ChannelState.Joined)
            {
                HasJoinedOnce = true;
                IsSubscribed = true;
                _exception = null;
                var joinedAttempt = _joinAttempt;
                var lease = CreateSubscriptionLeaseLocked(joinedAttempt, null);
                Volatile.Write(ref _currentSubscriptionLease, lease);
                Volatile.Write(ref _joinedBroadcastGuard, () => IsSubscriptionTokenCurrent(lease));
                pendingSubscribes = DrainPendingSubscribesLocked();
                bufferedPushes = DrainBufferedPushesForSendLocked(joinedAttempt);
            }

            // An error schedules a retry; it is not itself an in-flight retry.
            var alive = _disposed == 0;
            _retryEnabled = shouldRejoin && alive && _subscriptionRequested && (state == ChannelState.Closed || state == ChannelState.Errored);
            if (alive)
            {
                if (_retryEnabled)
                    _rejoinTimer.Start();
                else
                    _rejoinTimer.Stop();
            }

            attempt = _joinAttempt;
            committedAttempt = attempt;
            stateHandlers = _stateChangedHandlers.Snapshot;
            if (captureErrorHandlers)
                errorHandlers = _errorEventHandlers.Snapshot;
        }

        joinToCancel?.Cancel();
        foreach (var aborted in abortedPushes)
            aborted.Push.AbortIfTokenMatches(aborted.Token);

        if (state == ChannelState.Joined)
            CompletePendingSubscribesSuccess(pendingSubscribes, bufferedPushes, attempt);
        else if (failureError != null)
            CompletePendingSubscribesError(pendingSubscribes, failureError);

        InvokeStateHandlers(stateHandlers, state, attempt);
        return true;
    }

    private void InvokeStateHandlers(StateChangedHandler[] handlers, ChannelState state, int? expectedAttempt = null)
    {
        foreach (var handler in handlers)
        {
            if (expectedAttempt is { } attempt && Volatile.Read(ref _joinAttempt) != attempt)
                return;
            try
            {
                handler.Invoke(this, state);
            }
            catch (Exception ex)
            {
                try { Debugger.Instance.Log(this, $"Channel state observer failed during {state} for [{Topic}].", ex); }
                catch { /* A diagnostic consumer must not abort channel lifecycle notifications. */ }
            }
        }
    }

    private void InvokeErrorHandlers(ErrorEventHandler[] handlers, RealtimeException error, int? expectedAttempt = null)
    {
        foreach (var handler in handlers)
        {
            if (expectedAttempt is { } attempt && Volatile.Read(ref _joinAttempt) != attempt)
                return;
            try
            {
                handler.Invoke(this, error);
            }
            catch (Exception ex)
            {
                try { Debugger.Instance.Log(this, $"Channel error observer failed for [{Topic}].", ex); }
                catch { /* A diagnostic consumer must not abort remaining error observers. */ }
            }
        }
    }

    /// <summary>
    /// Registers a message received listener, called when a socket message is received for this channel.
    /// </summary>
    /// <param name="messageReceivedHandler"></param>
    public void AddMessageReceivedHandler(MessageReceivedHandler messageReceivedHandler) =>
        _messageReceivedHandlers.Add(messageReceivedHandler);

    /// <summary>
    /// Removes a message received listener.
    /// </summary>
    /// <param name="messageReceivedHandler"></param>
    public void RemoveMessageReceivedHandler(MessageReceivedHandler messageReceivedHandler) =>
        _messageReceivedHandlers.Remove(messageReceivedHandler);

    /// <summary>
    /// Clears message received listeners.
    /// </summary>
    public void ClearMessageReceivedHandlers() =>
        _messageReceivedHandlers.Clear();

    /// <summary>
    /// Notifies registered listeners that a channel message has been received.
    /// </summary>
    /// <param name="message"></param>
    private void NotifyMessageReceived(SocketResponse message)
    {
        foreach (var handler in _messageReceivedHandlers.Snapshot)
        {
            try
            {
                handler.Invoke(this, message);
            }
            catch (Exception ex)
            {
                // Isolate observer failures so a throwing message listener cannot abort
                // subsequent presence_state, presence_diff, broadcast, or system handling.
                try { Debugger.Instance.Log(this, $"Channel message observer failed for [{Topic}].", ex); }
                catch { /* A diagnostic consumer must not abort channel message dispatch. */ }
            }
        }
    }

    /// <summary>
    /// Add a postgres changes listener. Should be paired with <see cref="Register"/>.
    /// </summary>
    /// <param name="listenType">The type of event this callback should process.</param>
    /// <param name="postgresChangeHandler"></param>
    public void AddPostgresChangeHandler(ListenType listenType, PostgresChangesHandler postgresChangeHandler)
    {
        BindPostgresChangesHandler(listenType, postgresChangeHandler);
    }

    /// <summary>
    /// Removes a postgres changes listener.
    /// </summary>
    /// <param name="listenType">The type of event this callback was registered to process.</param>
    /// <param name="postgresChangeHandler"></param>
    public void RemovePostgresChangeHandler(ListenType listenType, PostgresChangesHandler postgresChangeHandler)
    {
        RemovePostgresChangesFromBinding(listenType, postgresChangeHandler);
    }

    /// <summary>
    /// Clears all postgres changes listeners.
    /// </summary>
    public void ClearPostgresChangeHandlers()
    {
        _bindings.Clear();
    }

    /// <summary>
    /// Adds an error event handler.
    /// </summary>
    /// <param name="handler"></param>
    public void AddErrorHandler(ErrorEventHandler handler) =>
        _errorEventHandlers.Add(handler);

    /// <summary>
    /// Removes an error event handler
    /// </summary>
    /// <param name="handler"></param>
    /// <exception cref="NotImplementedException"></exception>
    public void RemoveErrorHandler(ErrorEventHandler handler) =>
        _errorEventHandlers.Remove(handler);

    /// <summary>
    /// Clears Error Event Handlers
    /// </summary>
    public void ClearErrorHandlers() =>
        _errorEventHandlers.Clear();

    private void NotifyErrorOccurred(
        RealtimeException exception,
        bool requireSubscriptionRequested = false,
        int? expectedAttempt = null)
    {
        if (Volatile.Read(ref _disposed) != 0)
            return;

        if (!NotifyStateChangedCore(
            ChannelState.Errored,
            shouldRejoin: true,
            requireSubscriptionRequested: requireSubscriptionRequested,
            error: exception,
            expectedAttempt: expectedAttempt,
            captureErrorHandlers: true,
            out var errorHandlers,
            out var attempt))
            return;

        InvokeErrorHandlers(errorHandlers, exception, attempt);
    }

    /// <summary>
    /// Notifies listeners of a postgres change message being received.
    /// </summary>
    /// <param name="eventType"></param>
    /// <param name="response"></param>
    private void NotifyPostgresChanges(EventType eventType, PostgresChangesResponse response)
    {
        var listenType = eventType switch
        {
            EventType.Insert => ListenType.Inserts,
            EventType.Delete => ListenType.Deletes,
            EventType.Update => ListenType.Updates,
            _ => ListenType.All
        };

        InvokeProperlyHandlerFromBind(listenType, response);
    }

    /// <summary>
    /// Registers postgres_changes options, can be called multiple times.
    ///
    /// Should be paired with <see cref="AddPostgresChangeHandler"/>
    /// </summary>
    /// <param name="postgresChangesOptions"></param>
    /// <returns></returns>
    public IRealtimeChannel Register(PostgresChangesOptions postgresChangesOptions)
    {
        PostgresChangesOptions.Add(postgresChangesOptions);

        BindPostgresChangesOptions(postgresChangesOptions);
        return this;
    }

    /// <summary>
    /// Subscribes to the channel given supplied Options/params.
    /// </summary>
    /// <param name="timeoutMs"></param>
    public Task<IRealtimeChannel> Subscribe(int timeoutMs = DefaultTimeout)
    {
        if (timeoutMs <= 0)
            throw new ArgumentOutOfRangeException(nameof(timeoutMs), timeoutMs, "Timeout must be greater than zero.");

        var tsc = new TaskCompletionSource<IRealtimeChannel>(TaskCreationOptions.RunContinuationsAsynchronously);
        ReservedJoinAttempt? reserved = null;

        lock (_lifecycleLock)
        {
            if (_disposed != 0)
                return Task.FromException<IRealtimeChannel>(new RealtimeException("Channel has been removed."));

            if (IsLeaving)
                return Task.FromException<IRealtimeChannel>(new RealtimeException("Channel is currently leaving."));

            if (State == ChannelState.Joined && IsSubscribed && CanPush)
                return Task.FromResult(this as IRealtimeChannel);

            _subscriptionRequested = true;
            _hasJoinedOnce = true;
            _pendingSubscribes.Add(tsc);
            // Atomically reserve the join attempt under _lifecycleLock so concurrent Subscribe()
            // callers attach to the same in-flight Joining attempt instead of sending duplicate joins.
            if (State != ChannelState.Joining || JoinPush == null)
                reserved = ReserveJoinAttemptLocked();
        }

        if (reserved.HasValue)
            ExecuteReservedJoin(reserved.Value, timeoutMs);

        return tsc.Task;
    }

    /// <summary>
    /// Unsubscribes from the channel.
    /// </summary>
    public IRealtimeChannel Unsubscribe()
    {
        Push? joinPush;
        string? priorTransmittedRef;
        string? inFlightJoinRef;
        string? retiringJoinPushRef;
        string? retiringQueuedRef;
        string? leaveJoinRef;
        RealtimeSocket.TransportSession? expectedSession;
        StateChangedHandler[] leavingHandlers;
        TaskCompletionSource<IRealtimeChannel>[] pendingSubscribes;
        TrackedPush[] bufferedPushes;
        RealtimeException closeError;
        int attempt;
        lock (_lifecycleLock)
        {
            if (_disposed != 0 || State == ChannelState.Leaving)
                return this;

            attempt = ++_joinAttempt;
            _subscriptionRequested = false;
            IsSubscribed = false;
            _retryEnabled = false;
            _initialPresenceStateAttempt = -1;
            _joinReplyAcknowledged = false;
            ClearLeaveBarrierLocked();
            Volatile.Write(ref _joinedBroadcastGuard, null);
            Volatile.Write(ref _currentSubscriptionLease, null);
            State = ChannelState.Leaving;
            if (_disposed == 0)
                _rejoinTimer.Stop();
            joinPush = JoinPush;
            JoinPush = null;
            CaptureRetiringJoinRefsLocked(
                joinPush,
                out priorTransmittedRef,
                out inFlightJoinRef,
                out retiringJoinPushRef,
                out retiringQueuedRef,
                out leaveJoinRef,
                out expectedSession);
            leavingHandlers = _stateChangedHandlers.Snapshot;
            pendingSubscribes = DrainPendingSubscribesLocked();
            bufferedPushes = DrainAllOutstandingPushesLocked();
            closeError = _exception ?? new RealtimeException("Channel closed before subscribing.");
        }
        joinPush?.RemoveMessageReceivedHandler(HandleJoinResponse);
        joinPush?.Cancel();
        foreach (var buffered in bufferedPushes)
            buffered.Push.AbortIfTokenMatches(buffered.Token);
        CompletePendingSubscribesError(pendingSubscribes, closeError);

        StateChangedHandler[]? closedHandlers = null;
        try
        {
            InvokeStateHandlers(leavingHandlers, ChannelState.Leaving, attempt);
        }
        finally
        {
            if (Volatile.Read(ref _disposed) == 0 && Volatile.Read(ref _joinAttempt) == attempt)
            {
                // The leave must carry the join_ref of the join it terminates and a map payload;
                // Phoenix silently discards it otherwise, leaving this client's presence tracked
                // forever. The stock Push helper sets join_ref only on joins, so push directly.
                var leaveRequest = new SocketRequest
                {
                    Topic = Topic,
                    Event = ChannelEventLeave,
                    Payload = new Dictionary<string, string>(),
                    Ref = Socket.MakeMsgRef(),
                    JoinRef = leaveJoinRef,
                    ResolveJoinRef = () => ConsumeTransmittedJoinRefIfMatching(
                        priorTransmittedRef, inFlightJoinRef, retiringJoinPushRef, retiringQueuedRef),
                };
                PushLeaveRequests(
                    expectedSession,
                    null,
                    leaveRequest,
                    priorTransmittedRef,
                    inFlightJoinRef,
                    retiringJoinPushRef,
                    retiringQueuedRef);
            }

            lock (_lifecycleLock)
            {
                if (_disposed == 0 && _joinAttempt == attempt)
                {
                    State = ChannelState.Closed;
                    closedHandlers = _stateChangedHandlers.Snapshot;
                }
            }
        }

        if (closedHandlers != null)
            InvokeStateHandlers(closedHandlers, ChannelState.Closed, attempt);

        return this;
    }

    internal sealed class TeardownCallbacks
    {
        public readonly bool FinalBroadcastQueued;
        public readonly TaskCompletionSource<IRealtimeChannel>[] PendingSubscribes;
        public readonly TrackedPush[] BufferedPushes;
        public readonly RealtimeException CloseError;
        public readonly StateChangedHandler[] LeavingHandlers;

        public TeardownCallbacks(
            bool finalBroadcastQueued,
            TaskCompletionSource<IRealtimeChannel>[] pendingSubscribes,
            TrackedPush[] bufferedPushes,
            RealtimeException closeError,
            StateChangedHandler[] leavingHandlers)
        {
            FinalBroadcastQueued = finalBroadcastQueued;
            PendingSubscribes = pendingSubscribes;
            BufferedPushes = bufferedPushes;
            CloseError = closeError;
            LeavingHandlers = leavingHandlers;
        }
    }

    /// <summary>
    /// Permanently unsubscribes and detaches this channel from its socket and retry timer.
    /// Serialized with <see cref="SendJoin"/> so an in-flight retry cannot enqueue a join after teardown.
    /// When a final broadcast is supplied and the channel is currently <see cref="ChannelState.Joined"/>,
    /// the broadcast and <c>phx_leave</c> are enqueued together on the same transport session.
    /// </summary>
    internal bool Teardown(string? finalBroadcastEvent = null, object? finalBroadcastPayload = null)
    {
        var callbacks = BeginTeardownAndQueueLeave(finalBroadcastEvent, finalBroadcastPayload);
        if (callbacks == null)
            return false;

        CompleteTeardownCallbacks(callbacks);
        return callbacks.FinalBroadcastQueued;
    }

    /// <summary>
    /// Marks this channel disposed, cancels pending join pushes, detaches socket state listeners,
    /// and queues the optional final broadcast + <c>phx_leave</c> without invoking any public callbacks.
    /// </summary>
    internal TeardownCallbacks? BeginTeardownAndQueueLeave(
        string? finalBroadcastEvent = null,
        object? finalBroadcastPayload = null)
    {
        Push? joinPush;
        string? priorTransmittedRef;
        string? inFlightJoinRef;
        string? retiringJoinPushRef;
        string? retiringQueuedRef;
        string? leaveJoinRef;
        bool sendFinalBroadcast;
        RealtimeSocket.TransportSession? expectedSession;
        StateChangedHandler[] leavingHandlers;
        TaskCompletionSource<IRealtimeChannel>[] pendingSubscribes;
        TrackedPush[] bufferedPushes;
        RealtimeException closeError;
        lock (_lifecycleLock)
        {
            if (_disposed != 0)
                return null;

            var wasJoined = State == ChannelState.Joined;
            var retiringLease = Volatile.Read(ref _currentSubscriptionLease);
            _disposed = 1;
            _joinAttempt++;
            _subscriptionRequested = false;
            IsSubscribed = false;
            _retryEnabled = false;
            _initialPresenceStateAttempt = -1;
            _joinReplyAcknowledged = false;
            ClearLeaveBarrierLocked();
            Volatile.Write(ref _joinedBroadcastGuard, null);
            Volatile.Write(ref _currentSubscriptionLease, null);
            State = ChannelState.Leaving;
            joinPush = JoinPush;
            JoinPush = null;
            CaptureRetiringJoinRefsLocked(
                joinPush,
                out priorTransmittedRef,
                out inFlightJoinRef,
                out retiringJoinPushRef,
                out retiringQueuedRef,
                out leaveJoinRef,
                out expectedSession);
            var joinedLeaseLive = Socket is not RealtimeSocket rtSock
                || (retiringLease?.Session is { } leaseSession
                    ? IsSessionLive(leaseSession) && ReferenceEquals(leaseSession, expectedSession)
                    : rtSock.ActiveSession == null);
            sendFinalBroadcast = wasJoined
                && joinedLeaseLive
                && !string.IsNullOrEmpty(finalBroadcastEvent)
                && finalBroadcastPayload != null;
            _rejoinTimer.Stop();
            _rejoinTimer.Elapsed -= HandleRejoinTimerElapsed;
            _rejoinTimer.Dispose();
            leavingHandlers = _stateChangedHandlers.Snapshot;
            pendingSubscribes = DrainPendingSubscribesLocked();
            bufferedPushes = DrainAllOutstandingPushesLocked();
            closeError = _exception ?? new RealtimeException("Channel closed before subscribing.");
        }

        joinPush?.RemoveMessageReceivedHandler(HandleJoinResponse);
        joinPush?.Cancel();
        Socket.RemoveStateChangedHandler(HandleSocketStateChanged);

        var finalBroadcast = sendFinalBroadcast
            ? new SocketRequest
            {
                Topic = Topic,
                Type = finalBroadcastEvent,
                Event = ChannelEventBroadcast,
                Payload = finalBroadcastPayload,
                Ref = Socket.MakeMsgRef(),
            }
            : null;

        var leaveRequest = new SocketRequest
        {
            Topic = Topic,
            Event = ChannelEventLeave,
            Payload = new Dictionary<string, string>(),
            Ref = Socket.MakeMsgRef(),
            JoinRef = leaveJoinRef,
            ResolveJoinRef = () => ConsumeTransmittedJoinRefIfMatching(
                priorTransmittedRef, inFlightJoinRef, retiringJoinPushRef, retiringQueuedRef),
        };

        var finalBroadcastQueued = PushLeaveRequests(
            expectedSession,
            finalBroadcast,
            leaveRequest,
            priorTransmittedRef,
            inFlightJoinRef,
            retiringJoinPushRef,
            retiringQueuedRef);
        return new TeardownCallbacks(finalBroadcastQueued, pendingSubscribes, bufferedPushes, closeError, leavingHandlers);
    }

    /// <summary>
    /// Faults pending subscribe tasks and invokes <see cref="ChannelState.Leaving"/> /
    /// <see cref="ChannelState.Closed"/> observers after the channel has already been evicted from
    /// the client registry and its departure/leave frames have been queued.
    /// </summary>
    internal void CompleteTeardownCallbacks(TeardownCallbacks callbacks)
    {
        foreach (var buffered in callbacks.BufferedPushes)
            buffered.Push.AbortIfTokenMatches(buffered.Token);
        CompletePendingSubscribesError(callbacks.PendingSubscribes, callbacks.CloseError);

        StateChangedHandler[] closedHandlers;
        try
        {
            InvokeStateHandlers(callbacks.LeavingHandlers, ChannelState.Leaving);
        }
        finally
        {
            lock (_lifecycleLock)
            {
                State = ChannelState.Closed;
                closedHandlers = _stateChangedHandlers.Snapshot;
            }
        }

        InvokeStateHandlers(closedHandlers, ChannelState.Closed);
    }

    /// <summary>
    /// Detaches this channel from its socket and disposes its retry timer without sending a leave frame.
    /// </summary>
    internal void DisposeResources()
    {
        Push? joinPush;
        TaskCompletionSource<IRealtimeChannel>[] pendingSubscribes;
        TrackedPush[] bufferedPushes;
        RealtimeException closeError;
        lock (_lifecycleLock)
        {
            if (_disposed != 0)
                return;

            _disposed = 1;
            _joinAttempt++;
            _subscriptionRequested = false;
            IsSubscribed = false;
            _retryEnabled = false;
            _initialPresenceStateAttempt = -1;
            _joinReplyAcknowledged = false;
            ClearLeaveBarrierLocked();
            Volatile.Write(ref _joinedBroadcastGuard, null);
            joinPush = JoinPush;
            JoinPush = null;
            lock (JoinRefSyncLock)
            {
                _lastQueuedJoinRef = null;
                Volatile.Write(ref _transmittedJoinRef, null);
                Volatile.Write(ref _transmittedSessionEntry, null);
                Volatile.Write(ref _inFlightJoinWrite, null);
            }
            _rejoinTimer.Stop();
            _rejoinTimer.Elapsed -= HandleRejoinTimerElapsed;
            _rejoinTimer.Dispose();
            pendingSubscribes = DrainPendingSubscribesLocked();
            bufferedPushes = DrainAllOutstandingPushesLocked();
            closeError = _exception ?? new RealtimeException("Channel closed before subscribing.");
        }

        joinPush?.RemoveMessageReceivedHandler(HandleJoinResponse);
        joinPush?.Cancel();
        foreach (var buffered in bufferedPushes)
            buffered.Push.AbortIfTokenMatches(buffered.Token);
        Socket.RemoveStateChangedHandler(HandleSocketStateChanged);
        CompletePendingSubscribesError(pendingSubscribes, closeError);
    }

    /// <summary>
    /// Sends a `Push` request under this channel.
    ///
    /// Maintains a buffer in the event push is called prior to the channel being joined.
    /// </summary>
    /// <param name="eventName"></param>
    /// <param name="type"></param>
    /// <param name="payload"></param>
    /// <param name="timeoutMs"></param>
    public Push Push(string eventName, string? type = null, object? payload = null, int timeoutMs = DefaultTimeout)
    {
        if (!_hasJoinedOnce)
        {
            throw new RealtimeException(
                $"Tried to push '{eventName}' to '{Topic}' before joining. Use `Channel.Subscribe()` before pushing events")
            {
                Reason = FailureHint.Reason.ChannelNotOpen
            };
        }

        var push = new Push(Socket, this, eventName, type, payload, timeoutMs);
        Enqueue(push);

        return push;
    }

    /// <summary>
    /// Sends a broadcast payload straight to the socket without allocating a tracked <see cref="Push"/>.
    ///
    /// <see cref="Push"/> registers a socket message handler and a timeout timer that are only released
    /// when a reply with a matching ref arrives; with `broadcastAck = false` no reply ever comes, so the
    /// tracked path leaks one handler + timer per message. High-rate fire-and-forget streaming (and any
    /// broadcast that does not want an ack) should use this instead.
    ///
    /// Returns false (message dropped, not buffered) when the channel is not joined or the socket is
    /// disconnected — callers are expected to have a state-hydration path for missed messages.
    /// </summary>
    /// <param name="broadcastEventName"></param>
    /// <param name="payload"></param>
    public bool PushFireAndForget(string broadcastEventName, object payload)
    {
        var lease = Volatile.Read(ref _currentSubscriptionLease);
        var guard = Volatile.Read(ref _joinedBroadcastGuard);
        if (guard == null || !guard() || !Socket.IsConnected)
            return false;

        var request = new SocketRequest
        {
            Topic = Topic,
            Type = broadcastEventName,
            Event = ChannelEventBroadcast,
            Payload = payload,
            Ref = Socket.MakeMsgRef(),
            ShouldSend = guard,
            TryBeginSend = guard,
            ExpectedSession = lease?.Session,
        };

        if (Socket is RealtimeSocket realtimeSocket)
            return realtimeSocket.PushLive(request);

        Socket.Push(request);
        return true;
    }

    /// <summary>
    /// Sends an arbitrary payload with a given payload type (<see cref="ChannelEventName"/>)
    /// </summary>
    /// <param name="eventName"></param>
    /// <param name="type"></param>
    /// <param name="payload"></param>
    /// <param name="timeoutMs"></param>
    public Task<bool> Send(ChannelEventName eventName, string? type, object payload, int timeoutMs = DefaultTimeout)
    {
        var tsc = new TaskCompletionSource<bool>();

        var ev = eventName switch
        {
            ChannelEventName.Broadcast => ChannelEventBroadcast,
            ChannelEventName.Presence => ChannelEventPresence,
            ChannelEventName.PostgresChanges => ChannelEventPostgresChanges,
            _ => Core.Helpers.GetMappedToAttr(eventName).Mapping
        };
        if (!_hasJoinedOnce)
        {
            throw new RealtimeException(
                $"Tried to push '{ev}' to '{Topic}' before joining. Use `Channel.Subscribe()` before pushing events")
            {
                Reason = FailureHint.Reason.ChannelNotOpen
            };
        }

        var push = new Push(Socket, this, ev, type, payload, timeoutMs);

        IRealtimePush<RealtimeChannel, SocketResponse>.MessageEventHandler? messageCallback = null;

        messageCallback = (_, message) =>
        {
            tsc.TrySetResult(IsSuccessfulSendReply(message));
            push.RemoveMessageReceivedHandler(messageCallback!);
        };

        push.AddMessageReceivedHandler(messageCallback);
        push.OnTimeout += (_, _) => tsc.TrySetResult(false);
        push.OnCancelled += (_, _) => tsc.TrySetResult(false);
        Enqueue(push);
        return tsc.Task;
    }

    internal static bool IsSuccessfulSendReply(SocketResponse? message)
    {
        if (message == null)
            return false;

        if (message._event == ChannelEventReply)
            return string.Equals(TryReadReplyStatus(message), PhoenixStatusOk, StringComparison.OrdinalIgnoreCase);

        if (message._event == ChannelEventPresenceDiff)
            return true;

        return message.Event != EventType.Unknown;
    }

    internal static string? TryReadReplyStatus(SocketResponse response)
    {
        var status = response.Payload?.Status;
        if (!string.IsNullOrEmpty(status))
            return status;

        if (string.IsNullOrEmpty(response.Json))
            return null;

        try
        {
            var statusToken = JObject.Parse(response.Json!)["payload"]?["status"];
            return statusToken is JValue { Type: JTokenType.String } stringValue
                ? (string?)stringValue.Value
                : null;
        }
        catch
        {
            return null;
        }
    }

    /// <summary>
    /// Rejoins the channel.
    /// </summary>
    /// <param name="timeoutMs"></param>
    public void Rejoin(int timeoutMs = DefaultTimeout)
    {
        if (timeoutMs <= 0)
            throw new ArgumentOutOfRangeException(nameof(timeoutMs), timeoutMs, "Timeout must be greater than zero.");
        if (Volatile.Read(ref _disposed) != 0 || IsLeaving) return;
        SendJoin(timeoutMs, restoreSubscriptionIntent: true);
    }

    /// <summary>
    /// Enqueues a message.
    /// </summary>
    /// <param name="push"></param>
    internal void Enqueue(Push push)
    {
        bool disposed;
        bool sendNow;
        lock (_lifecycleLock)
        {
            disposed = _disposed != 0;
            if (!disposed)
            {
                push.RecordInitialAdmissionLocked();
                LastPush = push;
                sendNow = CanPush;
                if (sendNow)
                {
                    var attempt = _joinAttempt;
                    var guard = Volatile.Read(ref _joinedBroadcastGuard) ?? (() => IsAttemptCurrent(attempt) && IsJoined);
                    BindPushGuard(push, guard);
                    var token = TrackPushLocked(push, buffered: false);
                    _pendingSends.Enqueue(new PendingSend(new TrackedPush(push, token), attempt));
                }
                else
                {
                    push.ChannelAttemptGuard = null;
                    TrackPushLocked(push, buffered: true);
                    push.StartTimeout();
                }
            }
            else
            {
                sendNow = false;
            }
        }

        if (disposed)
        {
            push.Abort();
            return;
        }

        if (sendNow)
            DrainPendingSends();
    }

    internal enum ResendRegistrationResult
    {
        Rejected = 0,
        SendNow = 1,
        Buffered = 2,
        Superseded = 3,
    }

    internal ResendRegistrationResult TryRegisterResend(
        Push push,
        int expectedGeneration,
        int previousRegistrationToken,
        out int registrationToken)
    {
        lock (_lifecycleLock)
        {
            if (_disposed != 0 || IsLeaving)
            {
                ReleasePushLocked(push, previousRegistrationToken);
                registrationToken = 0;
                return ResendRegistrationResult.Rejected;
            }

            var sendNow = CanPush;
            Func<bool>? guard = null;
            if (sendNow)
            {
                var attempt = _joinAttempt;
                guard = Volatile.Read(ref _joinedBroadcastGuard) ?? (() => IsAttemptCurrent(attempt) && IsJoined);
            }

            var candidateToken = _pushRegistrationSeq + 1;
            if (!push.TryAcceptChannelRegistration(expectedGeneration, candidateToken, guard))
            {
                ReleasePushLocked(push, previousRegistrationToken);
                registrationToken = 0;
                return ResendRegistrationResult.Superseded;
            }

            _pushRegistrationSeq = candidateToken;
            _trackedPushTokens[push] = candidateToken;
            if (sendNow)
            {
                _buffer.Remove(push);
                if (!_inflightPushes.Contains(push))
                    _inflightPushes.Add(push);
                _pendingSends.Enqueue(new PendingSend(new TrackedPush(push, candidateToken), _joinAttempt, expectedGeneration));
                registrationToken = candidateToken;
                return ResendRegistrationResult.SendNow;
            }

            // While not joined (e.g., Joining/Closed/Errored), reposition the resent push to the
            // tail of _buffer so newer resends preserve FIFO ordering relative to other buffered pushes.
            _inflightPushes.Remove(push);
            _buffer.Remove(push);
            _buffer.Add(push);
            registrationToken = candidateToken;
            return ResendRegistrationResult.Buffered;
        }
    }

    /// <summary>
    /// Generates the Join Push message by merging broadcast, presence, and postgres_changes options.
    /// </summary>
    /// <returns></returns>
    private Push GenerateJoinPush() => new(Socket, this, ChannelEventJoin,
        payload: new JoinPush(BroadcastOptions, PresenceOptions, PostgresChangesOptions));

    /// <summary>
    /// Generates an auth push.
    /// </summary>
    /// <returns></returns>
    private Push? GenerateAuthPush()
    {
        var accessToken = Options.RetrieveAccessToken();

        if (!string.IsNullOrEmpty(accessToken))
        {
            return new Push(Socket, this, ChannelAccessToken, payload: new Dictionary<string, string>
            {
                { "access_token", accessToken! }
            });
        }

        return null;
    }

    /// <summary>
    /// If the channel errors internally (phoenix error, not transport) attempt rejoining.
    /// </summary>
    /// <param name="sender"></param>
    /// <param name="e"></param>
    private void HandleRejoinTimerElapsed(object sender, ElapsedEventArgs e)
    {
        if (Volatile.Read(ref _disposed) != 0 || !_retryEnabled || !Socket.IsConnected || (State != ChannelState.Closed && State != ChannelState.Errored))
            return;

        if (Debugger.Instance.HasDebugHandlers)
            Debugger.Instance.Log(this, $"Rejoin Timer Elapsed: Attempting to rejoin [{Topic}]");

        SendJoin(DefaultTimeout, requireSubscriptionRequested: true, requireRetryEligible: true);
    }

    private readonly struct ReservedJoinAttempt
    {
        public readonly int Attempt;
        public readonly Push? PreviousJoin;
        public readonly Push JoinPush;
        public readonly StateChangedHandler[] StateHandlers;

        public ReservedJoinAttempt(
            int attempt,
            Push? previousJoin,
            Push joinPush,
            StateChangedHandler[] stateHandlers)
        {
            Attempt = attempt;
            PreviousJoin = previousJoin;
            JoinPush = joinPush;
            StateHandlers = stateHandlers;
        }
    }

    private ReservedJoinAttempt ReserveJoinAttemptLocked()
    {
        var attempt = ++_joinAttempt;
        var previousJoin = JoinPush;
        _initialPresenceStateAttempt = -1;
        _joinReplyAcknowledged = false;
        ClearLeaveBarrierLocked();
        Volatile.Write(ref _joinedBroadcastGuard, null);
        Volatile.Write(ref _activeJoinSession, null);
        Volatile.Write(ref _currentSubscriptionLease, null);
        IsSubscribed = false;
        State = ChannelState.Joining;
        _retryEnabled = false;
        _rejoinTimer.Stop();

        var joinPush = GenerateJoinPush();
        joinPush.AddMessageReceivedHandler(HandleJoinResponse);
        joinPush.OnTimeout += HandleJoinTimeout;
        JoinPush = joinPush;
        return new ReservedJoinAttempt(attempt, previousJoin, joinPush, _stateChangedHandlers.Snapshot);
    }

    /// <summary>
    /// Sends the phoenix server a join message.
    /// </summary>
    /// <param name="timeoutMs"></param>
    /// <param name="requireSubscriptionRequested"></param>
    /// <param name="requireRetryEligible"></param>
    /// <param name="restoreSubscriptionIntent"></param>
    private void SendJoin(
        int timeoutMs = DefaultTimeout,
        bool requireSubscriptionRequested = false,
        bool requireRetryEligible = false,
        bool restoreSubscriptionIntent = false)
    {
        if (timeoutMs <= 0)
            throw new ArgumentOutOfRangeException(nameof(timeoutMs), timeoutMs, "Timeout must be greater than zero.");

        ReservedJoinAttempt reserved;
        lock (_lifecycleLock)
        {
            if (_disposed != 0
                || IsLeaving
                || (requireSubscriptionRequested && !_subscriptionRequested)
                || (requireRetryEligible && (!_retryEnabled || !Socket.IsConnected || (State != ChannelState.Closed && State != ChannelState.Errored))))
                return;

            if (restoreSubscriptionIntent)
                _subscriptionRequested = true;

            reserved = ReserveJoinAttemptLocked();
        }

        ExecuteReservedJoin(reserved, timeoutMs);
    }

    private void ExecuteReservedJoin(ReservedJoinAttempt reserved, int timeoutMs)
    {
        var attempt = reserved.Attempt;
        var joinPush = reserved.JoinPush;

        reserved.PreviousJoin?.RemoveMessageReceivedHandler(HandleJoinResponse);
        reserved.PreviousJoin?.Cancel();

        InvokeStateHandlers(reserved.StateHandlers, ChannelState.Joining, attempt);

        try
        {
            lock (_lifecycleLock)
            {
                if (_disposed != 0 || _joinAttempt != attempt || !ReferenceEquals(JoinPush, joinPush))
                {
                    joinPush.RemoveMessageReceivedHandler(HandleJoinResponse);
                    joinPush.Cancel();
                    return;
                }

                string? priorTransmittedRef = null;
                Action<string>? registeredWaiter = null;
                if (PostgresChangesOptions.Count > 0 && Socket.IsConnected)
                {
                    if (Socket is RealtimeSocket rtSocket)
                    {
                        Action<string> waiter = abortedRef => ReleaseLeaveBarrierIfWaitingFor(abortedRef, attempt);
                        if (rtSocket.TryGetActiveOrPendingTopicJoinRef(Topic, out priorTransmittedRef, waiter))
                            registeredWaiter = waiter;
                    }
                    priorTransmittedRef ??= GetLiveFallbackTransmittedJoinRef();
                }
                if (PostgresChangesOptions.Count > 0 && priorTransmittedRef != null && Socket.IsConnected)
                {
                    // Phoenix v1 omits join_ref from server pushes and Supabase emits postgres_changes
                    // "system" status with ref: null. Explicitly leave the prior server channel and
                    // wait for its phx_close/phx_error (or bounded fallback after an ambiguous Phoenix
                    // 1.8.18 phx_reply ok) before sending the replacement phx_join so no stale
                    // unreferenced system frame from the old server channel can arrive after the new ACK.
                    var leaveRef = Socket.MakeMsgRef();
                    Volatile.Write(ref _leaveBarrierJoinRef, priorTransmittedRef);
                    _leaveBarrierReplyRef = leaveRef;
                    _leaveBarrierClearedWaiter = registeredWaiter;
                    _leaveBarrierTimeoutMs = timeoutMs;
                    joinPush.StartTimeout(timeoutMs);
                    Socket.Push(new SocketRequest
                    {
                        Topic = Topic,
                        Event = ChannelEventLeave,
                        Payload = new Dictionary<string, string>(),
                        Ref = leaveRef,
                        JoinRef = priorTransmittedRef,
                        ShouldSend = () => IsAttemptCurrent(attempt) && Volatile.Read(ref _leaveBarrierJoinRef) == priorTransmittedRef,
                        ResolveJoinRef = () =>
                        {
                            var active = (Socket is RealtimeSocket rs ? rs.GetActiveTopicJoinRef(Topic) : null)
                                ?? GetLiveFallbackTransmittedJoinRef();
                            return active == priorTransmittedRef ? priorTransmittedRef : null;
                        },
                        OnJoinRefMissing = () => ReleaseLeaveBarrierIfWaitingFor(priorTransmittedRef, attempt),
                    });
                }
                else
                {
                    if (registeredWaiter != null && priorTransmittedRef != null && Socket is RealtimeSocket unregisterSocket)
                        unregisterSocket.UnregisterTopicJoinRefCleared(Topic, priorTransmittedRef, registeredWaiter);
                    joinPush.Resend(timeoutMs);
                    _lastQueuedJoinRef = joinPush.Ref;
                }
            }
        }
        catch (Exception ex)
        {
            NotifyErrorOccurred(
                new RealtimeException($"Failed to send join for [{Topic}]: {ex.Message}", ex),
                requireSubscriptionRequested: false,
                expectedAttempt: attempt);
            throw;
        }
    }

    private void HandleJoinTimeout(object? sender, EventArgs e)
    {
        Push? timedOut;
        RealtimeException error;
        StateChangedHandler[] stateHandlers;
        ErrorEventHandler[] errorHandlers;
        TaskCompletionSource<IRealtimeChannel>[] pendingSubscribes;
        TrackedPush[] abortedPushes;
        int attempt;
        lock (_lifecycleLock)
        {
            if (_disposed != 0 || !ReferenceEquals(sender, JoinPush) || State != ChannelState.Joining)
                return;

            attempt = ++_joinAttempt;
            timedOut = JoinPush;
            JoinPush = null;
            _joinReplyAcknowledged = false;
            ClearLeaveBarrierLocked();
            Volatile.Write(ref _joinedBroadcastGuard, null);
            Volatile.Write(ref _activeJoinSession, null);
            Volatile.Write(ref _currentSubscriptionLease, null);
            error = new RealtimeException("Push Timeout")
            {
                Reason = FailureHint.Reason.PushTimeout
            };
            _exception = error;
            IsSubscribed = false;
            State = ChannelState.Errored;
            _retryEnabled = _subscriptionRequested;
            if (_retryEnabled)
                _rejoinTimer.Start();
            stateHandlers = _stateChangedHandlers.Snapshot;
            errorHandlers = _errorEventHandlers.Snapshot;
            pendingSubscribes = DrainPendingSubscribesLocked();
            abortedPushes = DrainAllOutstandingPushesLocked();
        }

        timedOut?.RemoveMessageReceivedHandler(HandleJoinResponse);
        timedOut?.Cancel();
        foreach (var aborted in abortedPushes)
            aborted.Push.AbortIfTokenMatches(aborted.Token);
        CompletePendingSubscribesError(pendingSubscribes, error);

        InvokeStateHandlers(stateHandlers, ChannelState.Errored, attempt);
        InvokeErrorHandlers(errorHandlers, error, attempt);
    }

    /// <summary>
    /// Handles a received join response (received after sending on subscribe/reconnection)
    /// </summary>
    /// <param name="sender"></param>
    /// <param name="message"></param>
    private void HandleJoinResponse(IRealtimePush<RealtimeChannel, SocketResponse> sender, SocketResponse message)
    {
        if (Volatile.Read(ref _disposed) != 0
            || message._event != ChannelEventReply
            || !IsMessageFromCurrentTransportSession(message))
            return;

        if (string.IsNullOrEmpty(message.Json))
        {
            FailJoinAttempt(sender, message, $"Join reply missing JSON for [{Topic}].", clearTrackedJoinRef: false);
            return;
        }

        SocketResponse<PhoenixResponse>? obj;
        try
        {
            obj = JsonConvert.DeserializeObject<SocketResponse<PhoenixResponse>>(message.Json!,
                Options.SerializerSettings);
        }
        catch (Exception ex)
        {
            // A status:"ok" reply whose response body failed to deserialize may still have
            // an active server subscription, so preserve the tracked join ref for phx_leave.
            FailJoinAttempt(sender, message, $"Malformed join reply for [{Topic}]: {ex.Message}", clearTrackedJoinRef: false, inner: ex);
            return;
        }

        if (obj?.Payload == null)
        {
            FailJoinAttempt(sender, message, $"Join reply missing payload for [{Topic}].", clearTrackedJoinRef: false);
            return;
        }

        switch (obj.Payload.Status)
        {
            // A response was received from the channel
            case PhoenixStatusOk:
            {
                var joinedNow = false;
                StateChangedHandler[]? stateHandlers = null;
                TaskCompletionSource<IRealtimeChannel>[] pendingSubscribes = Array.Empty<TaskCompletionSource<IRealtimeChannel>>();
                TrackedPush[] bufferedPushes = Array.Empty<TrackedPush>();
                int attempt;
                lock (_lifecycleLock)
                {
                    if (_disposed != 0
                        || !ReferenceEquals(sender, JoinPush)
                        || State != ChannelState.Joining
                        || !IsMessageFromCurrentTransportSession(message))
                        return;

                    attempt = _joinAttempt;
                    _joinReplyAcknowledged = true;
                    obj.Payload.Response?.change?.ForEach(BindIdPostgresChanges);
                    _rejoinTimer.Stop();

                    // If postgres_changes options are specified, we need to wait for a system event
                    // that registers a successful subscription (see HandleSocketMessage.System)
                    if (PostgresChangesOptions.Count == 0)
                    {
                        State = ChannelState.Joined;
                        HasJoinedOnce = true;
                        IsSubscribed = true;
                        _exception = null;
                        _retryEnabled = false;
                        var joinedAttempt = attempt;
                        var lease = CreateSubscriptionLeaseLocked(joinedAttempt, message.ReceiveSession);
                        Volatile.Write(ref _currentSubscriptionLease, lease);
                        Volatile.Write(ref _joinedBroadcastGuard, () => IsSubscriptionTokenCurrent(lease));
                        joinedNow = true;
                        stateHandlers = _stateChangedHandlers.Snapshot;
                        pendingSubscribes = DrainPendingSubscribesLocked();
                        bufferedPushes = DrainBufferedPushesForSendLocked(joinedAttempt);
                    }
                }

                if (joinedNow)
                {
                    ((Push)sender).Cancel();
                    CompletePendingSubscribesSuccess(pendingSubscribes, bufferedPushes, attempt);
                }

                if (!IsAttemptCurrent(attempt))
                    return;

                var authPush = GenerateAuthPush();
                if (authPush != null)
                {
                    authPush.SendGuard = () => IsAttemptCurrent(attempt);
                    if (IsAttemptCurrent(attempt))
                        authPush.Send();
                }

                if (joinedNow)
                    InvokeStateHandlers(stateHandlers!, ChannelState.Joined, attempt);
                break;
            }
            case PhoenixStatusError:
                FailJoinAttempt(sender, message, message.Json, clearTrackedJoinRef: true);
                break;
            default:
                FailJoinAttempt(sender, message, $"Unexpected join reply status '{obj.Payload.Status}' for [{Topic}].", clearTrackedJoinRef: false);
                break;
        }
    }

    private void FailJoinAttempt(
        IRealtimePush<RealtimeChannel, SocketResponse> sender,
        SocketResponse message,
        string? errorMessage,
        bool clearTrackedJoinRef,
        Exception? inner = null)
    {
        RealtimeException error;
        StateChangedHandler[] stateHandlers;
        ErrorEventHandler[] errorHandlers;
        TaskCompletionSource<IRealtimeChannel>[] pendingSubscribes;
        TrackedPush[] abortedPushes;
        int attempt;
        lock (_lifecycleLock)
        {
            if (_disposed != 0
                || !ReferenceEquals(sender, JoinPush)
                || State != ChannelState.Joining
                || !IsMessageFromCurrentTransportSession(message))
                return;

            attempt = ++_joinAttempt;
            JoinPush = null;
            _joinReplyAcknowledged = false;
            ClearLeaveBarrierLocked();
            Volatile.Write(ref _joinedBroadcastGuard, null);
            Volatile.Write(ref _activeJoinSession, null);
            Volatile.Write(ref _currentSubscriptionLease, null);
            if (clearTrackedJoinRef && sender is Push failedPush && failedPush.Ref != null)
                ClearTrackedJoinRef(failedPush.Ref);
            error = inner != null
                ? new RealtimeException(errorMessage ?? "Channel join failure", inner)
                    { Reason = FailureHint.Reason.ChannelJoinFailure }
                : new RealtimeException(errorMessage)
                    { Reason = FailureHint.Reason.ChannelJoinFailure };
            _exception = error;
            State = ChannelState.Errored;
            _retryEnabled = _subscriptionRequested;
            if (_retryEnabled)
                _rejoinTimer.Start();
            stateHandlers = _stateChangedHandlers.Snapshot;
            errorHandlers = _errorEventHandlers.Snapshot;
            pendingSubscribes = DrainPendingSubscribesLocked();
            abortedPushes = DrainAllOutstandingPushesLocked();
        }

        ((Push)sender).RemoveMessageReceivedHandler(HandleJoinResponse);
        ((Push)sender).Cancel();
        foreach (var aborted in abortedPushes)
            aborted.Push.AbortIfTokenMatches(aborted.Token);
        CompletePendingSubscribesError(pendingSubscribes, error);

        InvokeStateHandlers(stateHandlers, ChannelState.Errored, attempt);
        InvokeErrorHandlers(errorHandlers, error, attempt);
    }

    /// <summary>
    /// Called when a socket message is received, parses the correct event handler to pass to.
    /// </summary>
    /// <param name="message"></param>
    internal void HandleSocketMessage(SocketResponse message)
    {
        if (Volatile.Read(ref _disposed) != 0 || !IsMessageFromCurrentTransportSession(message))
            return;

        // Supabase Realtime sends the initial presence_state with the SAME ref as the
        // join request. The join-reply filter below must not swallow it, otherwise a
        // late joiner never receives the roster of members already in the channel
        // (presence diffs arrive with a null ref and were never affected).
        if (message.Ref != null && message._event == ChannelEventReply)
        {
            if (TryHandleLeaveBarrierReply(message))
                return;
            if (message.Ref == JoinPush?.Ref)
                return;
        }

        if (message._event == ChannelEventClose || message._event == ChannelEventError)
        {
            // Both phx_close and phx_error terminate the channel process on Phoenix, so either
            // clears the active transmitted join ref and satisfies any leave barrier waiting on it.
            if (message.Ref != null)
                ClearTrackedJoinRef(message.Ref);

            int? expectedAttempt = null;
            Push? supersededBarrierPush = null;
            var releasedBarrier = false;
            lock (_lifecycleLock)
            {
                if (_disposed != 0)
                    return;

                if (_leaveBarrierJoinRef != null && message.Ref == _leaveBarrierJoinRef)
                {
                    supersededBarrierPush = ReleaseLeaveBarrierLocked();
                    releasedBarrier = true;
                }
                else
                {
                    // Ignore close/error frames belonging to a retired join on the same topic.
                    var joinRef = JoinPush?.Ref;
                    if ((message.JoinRef != null && message.JoinRef != joinRef)
                        || (message.Ref != null && message.Ref != joinRef))
                        return;

                    if (IsJoined || IsSubscribed || IsJoining)
                        expectedAttempt = _joinAttempt;
                }
            }

            if (releasedBarrier)
            {
                supersededBarrierPush?.RemoveMessageReceivedHandler(HandleJoinResponse);
                supersededBarrierPush?.Cancel();
                return;
            }

            if (expectedAttempt.HasValue)
            {
                NotifyErrorOccurred(
                    new RealtimeException($"Realtime channel received {message._event}."),
                    requireSubscriptionRequested: true,
                    expectedAttempt: expectedAttempt);
            }
            return;
        }

        // If we don't ignore this event we'll end up with double callbacks.
        if (message._event == "*") return;

        NotifyMessageReceived(message);

        switch (message.Event)
        {
            // If a channel is subscribed to postgres changes then we have a special case to account for:
            // A system event is emitted after the normal join ACK that says:
            // {"event":"system","payload":{"channel":"public:todos","extension":"postgres_changes","message":"Subscribed to PostgreSQL","status":"ok"}}
            // This switch case emits the join event after this has been received.
            case EventType.System:
            {
                int expectedAttempt;
                lock (_lifecycleLock)
                {
                    if (_disposed != 0 || !IsMessageFromCurrentTransportSession(message))
                        return;

                    if (State != ChannelState.Joined && (State != ChannelState.Joining || !_joinReplyAcknowledged))
                        return;

                    var currentJoinRef = JoinPush?.Ref;
                    if ((message.JoinRef != null && message.JoinRef != currentJoinRef)
                        || (message.Ref != null && message.Ref != currentJoinRef))
                        return;

                    expectedAttempt = _joinAttempt;
                }

                var obj = JsonConvert.DeserializeObject<SocketResponse<PhoenixResponse>>(message.Json!,
                    Options.SerializerSettings);

                if (obj?.Payload == null) return;

                switch (obj.Payload.Status)
                {
                    case PhoenixStatusOk:
                    {
                        Push? joinToCancel = null;
                        StateChangedHandler[]? stateHandlers = null;
                        TaskCompletionSource<IRealtimeChannel>[] pendingSubscribes = Array.Empty<TaskCompletionSource<IRealtimeChannel>>();
                        TrackedPush[] bufferedPushes = Array.Empty<TrackedPush>();
                        lock (_lifecycleLock)
                        {
                            var currentJoinRef = JoinPush?.Ref;
                            if (_disposed != 0
                                || _joinAttempt != expectedAttempt
                                || State != ChannelState.Joining
                                || !_joinReplyAcknowledged
                                || !IsMessageFromCurrentTransportSession(message)
                                || (message.JoinRef != null && message.JoinRef != currentJoinRef)
                                || (message.Ref != null && message.Ref != currentJoinRef))
                                break;

                            joinToCancel = JoinPush;
                            State = ChannelState.Joined;
                            HasJoinedOnce = true;
                            IsSubscribed = true;
                            _exception = null;
                            _retryEnabled = false;
                            _rejoinTimer.Stop();
                            var joinedAttempt = expectedAttempt;
                            var lease = CreateSubscriptionLeaseLocked(joinedAttempt, message.ReceiveSession);
                            Volatile.Write(ref _currentSubscriptionLease, lease);
                            Volatile.Write(ref _joinedBroadcastGuard, () => IsSubscriptionTokenCurrent(lease));
                            stateHandlers = _stateChangedHandlers.Snapshot;
                            pendingSubscribes = DrainPendingSubscribesLocked();
                            bufferedPushes = DrainBufferedPushesForSendLocked(joinedAttempt);
                        }

                        joinToCancel?.Cancel();
                        CompletePendingSubscribesSuccess(pendingSubscribes, bufferedPushes, expectedAttempt);
                        if (stateHandlers != null)
                            InvokeStateHandlers(stateHandlers, ChannelState.Joined, expectedAttempt);
                        break;
                    }
                    case PhoenixStatusError:
                        NotifyErrorOccurred(
                            new RealtimeException(message.Json) { Reason = FailureHint.Reason.ChannelJoinFailure },
                            requireSubscriptionRequested: true,
                            expectedAttempt: expectedAttempt);
                        break;
                }

                break;
            }
            // Handles Insert, Update, Delete
            case EventType.PostgresChanges:
            {
                var lease = Volatile.Read(ref _currentSubscriptionLease);
                var joinRef = lease?.JoinRef ?? JoinPush?.Ref;
                if (!IsJoined
                    || !IsMessageFromCurrentTransportSession(message)
                    || !IsSubscriptionTokenCurrent(lease)
                    || !IsBroadcastLeaseValid(lease, message.ReceiveSession)
                    || (message.JoinRef != null && message.JoinRef != joinRef)
                    || (message.Ref != null && message.Ref != joinRef))
                    break;

                PostgresChangesResponse? deserialized;
                try
                {
                    deserialized = JsonConvert.DeserializeObject<PostgresChangesResponse>(message.Json!,
                        Options.SerializerSettings);
                }
                catch (Exception ex)
                {
                    Debugger.Instance.Log(this, "Failed to deserialize postgres_changes message.", ex);
                    break;
                }

                if (deserialized?.Payload?.Data == null)
                    break;

                deserialized.Json = message.Json;
                deserialized.SerializerSettings = Options.SerializerSettings;

                // Revalidate the joined subscription lease after deserialization so an Unsubscribe()
                // or same-socket Rejoin() racing with deserialization cannot deliver stale row changes.
                if (IsJoined
                    && IsMessageFromCurrentTransportSession(message)
                    && IsSubscriptionTokenCurrent(lease)
                    && IsBroadcastLeaseValid(lease, message.ReceiveSession))
                    NotifyPostgresChanges(deserialized.Payload!.Data!.Type, deserialized);

                break;
            }
            case EventType.Broadcast:
            {
                var lease = Volatile.Read(ref _currentSubscriptionLease);
                var joinRef = lease?.JoinRef ?? JoinPush?.Ref;
                if (IsJoined
                    && IsMessageFromCurrentTransportSession(message)
                    && IsBroadcastLeaseValid(lease, message.ReceiveSession)
                    && (message.JoinRef == null || message.JoinRef == joinRef))
                {
                    message.SubscriptionLease = lease;
                    BroadcastHandler?.Invoke(this, message);
                }
                break;
            }
            case EventType.PresenceState:
            {
                SubscriptionLease? lease = null;
                lock (_lifecycleLock)
                {
                    if (_disposed != 0 || (!IsJoined && !IsJoining) || !IsMessageFromCurrentTransportSession(message))
                        break;

                    var attempt = _joinAttempt;
                    var joinRef = JoinPush?.Ref;
                    var frameJoinRef = message.JoinRef ?? message.Ref;
                    // Capture attempt, join ref, and transport atomically under _lifecycleLock so a
                    // stale frame from attempt A cannot acquire attempt B's lease or mark B ready.
                    var matchesCurrentJoin = frameJoinRef != null
                        ? joinRef != null && frameJoinRef == joinRef
                            && (message.JoinRef == null || message.JoinRef == joinRef)
                            && (message.Ref == null || message.Ref == joinRef)
                        : IsJoined;
                    if (!matchesCurrentJoin)
                        break;

                    var candidate = ResolvePresenceLeaseLocked(attempt, message.ReceiveSession);
                    if (!IsPresenceTokenCurrent(candidate))
                        break;

                    lease = candidate;
                }

                if (lease != null && IsPresenceTokenCurrent(lease))
                {
                    message.SubscriptionLease = lease;
                    PresenceSync?.Invoke(this, message);
                }
                break;
            }
            case EventType.PresenceDiff:
            {
                SubscriptionLease? lease = null;
                lock (_lifecycleLock)
                {
                    if (_disposed != 0 || (!IsJoined && !IsJoining) || !IsMessageFromCurrentTransportSession(message))
                        break;

                    var attempt = _joinAttempt;
                    // Once the current join attempt has accepted its initial presence_state, accept
                    // subsequent diffs for that same attempt even before a delayed join ACK arrives.
                    if (_initialPresenceStateAttempt != attempt)
                        break;

                    var joinRef = JoinPush?.Ref;
                    var refMatches = (message.JoinRef == null || (joinRef != null && message.JoinRef == joinRef))
                        && (message.Ref == null || (joinRef != null && message.Ref == joinRef));
                    if (!refMatches)
                        break;

                    var candidate = ResolvePresenceLeaseLocked(attempt, message.ReceiveSession);
                    if (!IsPresenceTokenCurrent(candidate))
                        break;

                    lease = candidate;
                }

                if (lease != null && IsPresenceTokenCurrent(lease))
                {
                    message.SubscriptionLease = lease;
                    PresenceDiff?.Invoke(this, message);
                }
                break;
            }
        }
    }

    private bool TryHandleLeaveBarrierReply(SocketResponse message)
    {
        string? barrierJoinRef;
        int barrierAttempt;
        lock (_lifecycleLock)
        {
            if (_leaveBarrierReplyRef == null || message.Ref != _leaveBarrierReplyRef)
                return false;
            barrierJoinRef = _leaveBarrierJoinRef;
            barrierAttempt = _joinAttempt;
        }

        PhoenixResponse? payload = null;
        if (!string.IsNullOrEmpty(message.Json))
        {
            payload = JsonConvert.DeserializeObject<SocketResponse<PhoenixResponse>>(
                message.Json!, Options.SerializerSettings)?.Payload;
        }

        // In Phoenix 1.8.18+, phx_leave returns phx_reply("ok") both when an active channel is
        // closing (followed immediately by phx_close) AND when the topic is already gone (with
        // no phx_close). Wait briefly for phx_close to drain any in-flight system push, then
        // release the barrier via a bounded grace fallback so recovery never stalls.
        if (payload?.Status == PhoenixStatusOk)
        {
            ScheduleLeaveBarrierCloseFallback(message.Ref!, barrierJoinRef, barrierAttempt);
            return true;
        }

        Push? supersededBarrierPush = null;
        lock (_lifecycleLock)
        {
            if (_disposed == 0 && _leaveBarrierReplyRef == message.Ref)
            {
                if (barrierJoinRef != null)
                    ClearTrackedJoinRef(barrierJoinRef);
                supersededBarrierPush = ReleaseLeaveBarrierLocked();
            }
        }

        supersededBarrierPush?.RemoveMessageReceivedHandler(HandleJoinResponse);
        supersededBarrierPush?.Cancel();
        return true;
    }

    private void ScheduleLeaveBarrierCloseFallback(string leaveReplyRef, string? barrierJoinRef, int barrierAttempt)
    {
        CancellationToken token;
        int graceMs;
        lock (_lifecycleLock)
        {
            if (_disposed != 0 || _joinAttempt != barrierAttempt || _leaveBarrierReplyRef != leaveReplyRef)
                return;

            if (_leaveBarrierGraceCts != null)
            {
                try { _leaveBarrierGraceCts.Cancel(); }
                catch { /* Ignore races with disposal. */ }
                _leaveBarrierGraceCts.Dispose();
            }

            var cts = new CancellationTokenSource();
            _leaveBarrierGraceCts = cts;
            token = cts.Token;
            graceMs = Math.Max(0, LeaveBarrierCloseGraceMs);
        }

        try
        {
            _ = Task.Delay(graceMs, token).ContinueWith(_ =>
            {
                Push? supersededBarrierPush = null;
                lock (_lifecycleLock)
                {
                    if (_disposed != 0 || _joinAttempt != barrierAttempt || _leaveBarrierReplyRef != leaveReplyRef)
                        return;

                    if (barrierJoinRef != null)
                        ClearTrackedJoinRef(barrierJoinRef);
                    supersededBarrierPush = ReleaseLeaveBarrierLocked();
                }

                supersededBarrierPush?.RemoveMessageReceivedHandler(HandleJoinResponse);
                supersededBarrierPush?.Cancel();
            }, CancellationToken.None, TaskContinuationOptions.OnlyOnRanToCompletion, TaskScheduler.Default);
        }
        catch (ObjectDisposedException)
        {
            // Barrier was already released or channel torn down before Task.Delay registered.
        }
    }

    private void ReleaseLeaveBarrierIfWaitingFor(string priorRef, int attempt)
    {
        Push? supersededBarrierPush = null;
        lock (_lifecycleLock)
        {
            if (_disposed != 0
                || _joinAttempt != attempt
                || _leaveBarrierJoinRef == null
                || !string.Equals(_leaveBarrierJoinRef, priorRef, StringComparison.Ordinal))
                return;

            ClearTrackedJoinRef(priorRef);
            supersededBarrierPush = ReleaseLeaveBarrierLocked();
        }

        supersededBarrierPush?.RemoveMessageReceivedHandler(HandleJoinResponse);
        supersededBarrierPush?.Cancel();
    }

    private Push? ReleaseLeaveBarrierLocked()
    {
        ClearLeaveBarrierLocked();
        if (_disposed != 0 || State != ChannelState.Joining || JoinPush == null)
            return null;

        // Replace the barrier Push with a fresh Push instance for the actual phx_join so a
        // racing barrier timeout callback already in flight cannot match JoinPush and cancel
        // the replacement join.
        var barrierPush = JoinPush;
        barrierPush.OnTimeout -= HandleJoinTimeout;
        var nextJoin = GenerateJoinPush();
        nextJoin.AddMessageReceivedHandler(HandleJoinResponse);
        nextJoin.OnTimeout += HandleJoinTimeout;
        JoinPush = nextJoin;
        nextJoin.Resend(_leaveBarrierTimeoutMs);
        _lastQueuedJoinRef = nextJoin.Ref;
        return barrierPush;
    }

    /// <summary>
    /// Create a Binding and add to a list
    /// </summary>
    /// <param name="options"></param>
    private void BindPostgresChangesOptions(PostgresChangesOptions options)
    {
        var founded = _bindings.FirstOrDefault(b => options.Equals(b.Options));
        if (founded != null) return;

        _bindings.Add(
            new Binding
            {
                Options = options,
            }
        );
    }

    /// <summary>
    /// Try to bind a PostgresChangesHandler to a PostgresChangesOptions
    /// </summary>
    /// <param name="listenType"></param>
    /// <param name="handler"></param>
    private void BindPostgresChangesHandler(ListenType listenType, PostgresChangesHandler handler)
    {
        var founded = _bindings.FirstOrDefault(b =>
            b.Options?.Event == Core.Helpers.GetMappedToAttr(listenType).Mapping &&
            b.Handler == null
        );
        if (founded != null)
        {
            founded.Handler = handler;
            founded.ListenType = listenType;
            return;
        }

        BindPostgresChangesHandlerGeneric(listenType, handler);

    }

    private void BindPostgresChangesHandlerGeneric(ListenType listenType, PostgresChangesHandler handler)
    {
        var founded = _bindings.FirstOrDefault(b =>
            (b.Options?.Event == Core.Helpers.GetMappedToAttr(listenType).Mapping || b.Options?.Event == "*") &&
            b.Handler == null
        );
        if (founded == null) return;

        founded.Handler = handler;
        founded.ListenType = listenType;
    }

    /// <summary>
    /// Filter the binding list and try to add an id from socket to its binding
    /// </summary>
    /// <param name="joinResponse"></param>
    private void BindIdPostgresChanges(PhoenixPostgresChangeResponse joinResponse)
    {
        var founded = _bindings.FirstOrDefault(b => b.Options != null &&
                                                    b.Options.Event == joinResponse.eventName &&
                                                    b.Options.Table == joinResponse.table &&
                                                    b.Options.Schema == joinResponse.schema &&
                                                    b.Options.Filter == joinResponse.filter);
        if (founded == null) return;
        founded.Id = joinResponse?.id;
    }

    /// <summary>
    /// Try to invoke the handler properly based on event type and socket response
    /// </summary>
    /// <param name="eventType"></param>
    /// <param name="response"></param>
    private void InvokeProperlyHandlerFromBind(ListenType eventType, PostgresChangesResponse response)
    {
        var all = _bindings.FirstOrDefault(b =>
        {
            if (b.Options == null && response.Payload == null && b.Handler == null) return false;

            return response.Payload != null && response.Payload.Ids.Contains(b.Id) && eventType != ListenType.All &&
                   b.ListenType == ListenType.All;
        });

        if (all != null)
        {
            all.Handler?.Invoke(this, response);
            return;
        }

        // Invoke all specific handler if possible
        _bindings.ForEach(binding =>
        {
            if (binding.ListenType != eventType) return;
            if (binding.Options == null || response.Payload == null || binding.Handler == null) return;

            if (response.Payload.Ids.Contains(binding.Id)) binding.Handler.Invoke(this, response);
        });
    }

    /// <summary>
    /// Remove handler from binding
    /// </summary>
    /// <param name="eventType"></param>
    /// <param name="handler"></param>
    private void RemovePostgresChangesFromBinding(ListenType eventType, PostgresChangesHandler handler)
    {
        var binding = _bindings.FirstOrDefault(b => b.Handler == handler && b.ListenType == eventType);
        if (binding == null) return;
        _bindings.Remove(binding);
    }
}
}

using System;
using System.Threading;
using Newtonsoft.Json;
using Supabase.Realtime.Channel;
namespace Supabase.Realtime.Socket
{
/// <summary>
/// Representation of a Socket Request, used by <see cref="Push"/>
/// </summary>
public class SocketRequest
{
    /// <summary>
    /// The type
    /// </summary>
    [JsonProperty("type", NullValueHandling = NullValueHandling.Ignore)]
    public string? Type { get; set; }

    /// <summary>
    /// The topic being sent to
    /// </summary>
    [JsonProperty("topic")]
    public string? Topic { get; set; }

    /// <summary>
    /// The Event name
    /// </summary>
    [JsonProperty("event")]
    public string? Event { get; set; }

    /// <summary>
    /// The json serializable payload
    /// </summary>
    [JsonProperty("payload")]
    public object? Payload { get; set; }

    /// <summary>
    /// The unique ref for this request.
    /// </summary>
    [JsonProperty("ref")]
    public string? Ref { get; set; }

    /// <summary>
    /// The join ref (if applicable)
    /// </summary>
    [JsonProperty("join_ref", NullValueHandling = NullValueHandling.Ignore)]
    public string? JoinRef { get; set; }

    /// <summary>
    /// Optional predicate evaluated right before encoding/sending a queued request.
    /// Allows cancelled or retired joins to be dropped if buffered while disconnected.
    /// </summary>
    [JsonIgnore]
    internal Func<bool>? ShouldSend { get; set; }

    /// <summary>
    /// Optional callback invoked inside the transport state lock immediately before writing to the socket
    /// with the exact TransportSession that will transmit this frame.
    /// </summary>
    [JsonIgnore]
    internal Action<RealtimeSocket.TransportSession>? OnSendStartingSession { get; set; }

    /// <summary>
    /// Optional callback invoked inside the transport state lock immediately before writing to the socket.
    /// Returns true if the request atomically claimed transmission; returning false skips the write.
    /// </summary>
    [JsonIgnore]
    internal Func<bool>? TryBeginSend { get; set; }

    /// <summary>
    /// Optional callback invoked inside the transport send section once the encoded frame is accepted.
    /// </summary>
    [JsonIgnore]
    internal Action? OnTransmitted { get; set; }

    /// <summary>
    /// Optional callback invoked outside transport locks after the encoded frame is accepted.
    /// </summary>
    [JsonIgnore]
    internal Action? OnTransmittedOutsideLocks { get; set; }

    /// <summary>
    /// Optional callback invoked inside the transport state lock when writing to the socket fails.
    /// </summary>
    [JsonIgnore]
    internal Action? OnSendFailed { get; set; }

    /// <summary>
    /// Optional callback invoked inside the transport send section with the exact session that accepted the frame.
    /// </summary>
    [JsonIgnore]
    internal Action<RealtimeSocket.TransportSession>? OnTransmittedSession { get; set; }

    /// <summary>
    /// Optional resolver evaluated in transport order immediately before encoding a leave frame.
    /// </summary>
    [JsonIgnore]
    internal Func<string?>? ResolveJoinRef { get; set; }

    /// <summary>
    /// Optional callback invoked outside transport locks when <see cref="ResolveJoinRef"/>
    /// returns null/empty and the queued leave frame is skipped.
    /// </summary>
    [JsonIgnore]
    internal Action? OnJoinRefMissing { get; set; }

    /// <summary>
    /// Marked true when <see cref="RealtimeSocket"/> handles this request through its async send queue,
    /// including for subclasses that inherit or delegate to <see cref="RealtimeSocket.Push"/>.
    /// </summary>
    [JsonIgnore]
    internal bool HandledByRealtimeSocketQueue { get; set; }

    /// <summary>
    /// Optional transport session expected by a live-only send or atomic paired teardown.
    /// </summary>
    [JsonIgnore]
    internal RealtimeSocket.TransportSession? ExpectedSession { get; set; }

    /// <summary>
    /// True when the configured encoder explicitly rejected/skipped this request via <see cref="SkipEncode"/>.
    /// </summary>
    [JsonIgnore]
    public bool EncodeSkipped { get; private set; }

    [JsonIgnore]
    private Action? _onEncodeSkipped;

    internal void BeginEncode(Action onEncodeSkipped)
    {
        EncodeSkipped = false;
        Volatile.Write(ref _onEncodeSkipped, onEncodeSkipped);
    }

    internal void EndEncode(Action onEncodeSkipped)
    {
        Interlocked.CompareExchange(ref _onEncodeSkipped, null, onEncodeSkipped);
    }

    /// <summary>
    /// Signals the socket send queue that the encoder intentionally rejected this request
    /// and will not invoke the send callback, allowing subsequent queued frames to proceed.
    /// </summary>
    public void SkipEncode()
    {
        EncodeSkipped = true;
        Interlocked.Exchange(ref _onEncodeSkipped, null)?.Invoke();
    }
}
}

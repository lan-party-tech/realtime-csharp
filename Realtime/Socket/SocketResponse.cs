using Newtonsoft.Json;
using Supabase.Realtime.Interfaces;
using static Supabase.Realtime.Constants;
namespace Supabase.Realtime.Socket
{
/// <summary>
/// A SocketResponse with support for Generically typed Payload
/// </summary>
/// <typeparam name="T"></typeparam>
public class SocketResponse<T> : SocketResponse where T : class
{
	/// <inheritdoc />
	public SocketResponse(JsonSerializerSettings serializerSettings) : base(serializerSettings)
	{ }

	/// <summary>
	/// The typed payload response
	/// </summary>
	[JsonProperty("payload")]
	public new T? Payload { get; set; }
}

/// <summary>
/// Representation of a Socket Response.
/// </summary>
public class SocketResponse : IRealtimeSocketResponse
{
	internal JsonSerializerSettings SerializerSettings;

	/// <summary>
	/// Represents a socket response
	/// </summary>
	/// <param name="serializerSettings"></param>
	public SocketResponse(JsonSerializerSettings serializerSettings)
	{
		SerializerSettings = serializerSettings;
	}

	/// <summary>
	/// The internal realtime topic.
	/// </summary>
	[JsonProperty("topic")]
	public string? Topic { get; set; }

	/// <summary>
	/// The internal, raw event given by the socket
	/// </summary>
	[JsonProperty("event")]
	public string? _event { get; set; }

	/// <summary>
	/// The typed, parsed event given by this library. 
	/// </summary>
	[JsonIgnore]
	public EventType Event
	{
		get
		{
			return _event switch
			{
				ChannelEventPresenceState => EventType.PresenceState,
				ChannelEventPresenceDiff => EventType.PresenceDiff,
				ChannelEventBroadcast => EventType.Broadcast,
				ChannelEventPostgresChanges => EventType.PostgresChanges,
				ChannelEventSystem => EventType.System,
				ChannelEventReply => EventType.PostgresChanges,
				_ => Payload?.Type ?? EventType.Unknown
			};
		}
	}

	/// <summary>
	/// The payload/response.
	/// </summary>
	[JsonProperty("payload")]
	public SocketResponsePayload? Payload { get; set; }

	/// <summary>
	/// An internal reference to this particular feedback loop.
	/// </summary>
	[JsonProperty("ref")]
	public string? Ref { get; set; }

	/// <summary>
	/// The server-provided join reference identifying which subscription emitted this frame, if present.
	/// </summary>
	[JsonProperty("join_ref")]
	public string? JoinRef { get; set; }

	/// <summary>
	/// The raw JSON string of the received data.
	/// </summary>
	[JsonIgnore]
	internal string? Json { get; set; }

	/// <summary>
	/// The transport session that received this frame, if dispatched from <see cref="RealtimeSocket"/>.
	/// </summary>
	[JsonIgnore]
	internal RealtimeSocket.TransportSession? ReceiveSession { get; set; }

	/// <summary>
	/// The socket connection generation observed when this frame was received.
	/// </summary>
	[JsonIgnore]
	internal long ReceiveGeneration { get; set; }

	/// <summary>
	/// The monotonic per-session receive sequence assigned when this frame arrived on the transport,
	/// or <c>-1</c> if not received through <see cref="RealtimeSocket"/>.
	/// </summary>
	[JsonIgnore]
	internal long ReceiveSequence { get; set; } = -1;

	/// <summary>
	/// The channel subscription lease active when this broadcast was dispatched.
	/// </summary>
	[JsonIgnore]
	internal object? SubscriptionLease { get; set; }

	/// <summary>
	/// Atomic claim flag (0 = unclaimed, 1 = claimed) ensuring a single fallback
	/// <c>presence_diff</c> completes at most one outstanding presence <see cref="Channel.Push"/>.
	/// </summary>
	[JsonIgnore]
	internal int PresenceDiffClaimed;
}
}

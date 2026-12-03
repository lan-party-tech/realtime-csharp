using System.Collections.Generic;
using Newtonsoft.Json;
using Supabase.Realtime.Broadcast;
using Supabase.Realtime.PostgresChanges;
using Supabase.Realtime.Presence;
namespace Supabase.Realtime.Channel
{
internal class JoinPush
{
	[JsonProperty("config")]
	public JoinPushConfig Config { get; private set; }

	/// <summary>
	/// The player's token, sent with the join (as realtime-js does) so Realtime checks the channel's
	/// postgres_changes subscriptions as the player instead of as anon.
	/// </summary>
	[JsonProperty("access_token", NullValueHandling = NullValueHandling.Ignore)]
	public string? AccessToken { get; private set; }

	public JoinPush(BroadcastOptions? broadcastOptions = null, PresenceOptions? presenceOptions = null, List<PostgresChangesOptions>? postgresChangesOptions = null, string? accessToken = null)
	{
		AccessToken = string.IsNullOrEmpty(accessToken) ? null : accessToken;
		Config = new JoinPushConfig
		{
			Broadcast = broadcastOptions,
			Presence = presenceOptions,
			PostgresChanges = postgresChangesOptions ?? new List<PostgresChangesOptions>()
		};
	}

	internal class JoinPushConfig
	{
		[JsonProperty("broadcast", NullValueHandling = NullValueHandling.Ignore)]
		public BroadcastOptions? Broadcast { get; set; }

		[JsonProperty("presence", NullValueHandling = NullValueHandling.Ignore)]
		public PresenceOptions? Presence { get; set; }

		[JsonProperty("postgres_changes", NullValueHandling = NullValueHandling.Ignore)]
		public List<PostgresChangesOptions> PostgresChanges { get; set; } = new List<PostgresChangesOptions> { };
	}
}
}

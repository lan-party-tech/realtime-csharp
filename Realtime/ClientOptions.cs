using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using Newtonsoft.Json;
using Supabase.Realtime.Socket;
namespace Supabase.Realtime
{
/// <summary>
/// Options used when initializing a <see cref="Client"/>
/// </summary>
public class ClientOptions
{
    private const string DefaultDateTimeFormat = @"yyyy'-'MM'-'dd' 'HH':'mm':'ss.FFFFFFK";

    private static readonly Func<int, TimeSpan> DefaultReconnectAfterInterval = tries =>
    {
        var intervals = new[] { 30, 45, 60, 120 };
        return TimeSpan.FromSeconds(tries < intervals.Length ? intervals[tries] : intervals[intervals.Length - 1]);
    };

    private readonly ClientOptions? _source;
    private readonly Action<object, Action<string>>? _defaultEncode;
    private readonly Action<string, Action<SocketResponse?>>? _defaultDecode;
    private Action<object, Action<string>>? _encode;
    private Action<string, Action<SocketResponse?>>? _decode;
    private SocketOptionsParameters? _parameters;
    private string? _transport;
    private TimeSpan? _timeout;
    private int? _eventsPerSecond;
    private TimeSpan? _heartbeatInterval;
    private Func<int, TimeSpan>? _reconnectAfterInterval;
    private string? _dateTimeFormat;
    private bool? _logRawSocketMessages;
    private bool? _logBroadcastSocketMessages;

    /// <summary>
    /// Initializes a new <see cref="ClientOptions"/> instance with default settings.
    /// </summary>
    public ClientOptions()
    {
        Headers = new Dictionary<string, string>();
    }

    private ClientOptions(
        ClientOptions? source,
        Action<object, Action<string>> defaultEncode,
        Action<string, Action<SocketResponse?>> defaultDecode)
    {
        _source = source;
        _defaultEncode = defaultEncode;
        _defaultDecode = defaultDecode;
        Headers = source?.Headers ?? new Dictionary<string, string>();
    }

    internal SocketOptionsParameters EffectiveParameters => Parameters;

    internal Dictionary<string, string> BuildEffectiveHeaders(Dictionary<string, string>? dynamicHeaders)
    {
        var merged = new Dictionary<string, string>(Headers);

        if (dynamicHeaders != null)
        {
            foreach (var entry in dynamicHeaders)
            {
                if (!merged.ContainsKey(entry.Key))
                    merged[entry.Key] = entry.Value;
            }
        }

        return merged;
    }

    internal static ClientOptions BindForClient(
        ClientOptions? source,
        Action<object, Action<string>> defaultEncode,
        Action<string, Action<SocketResponse?>> defaultDecode) =>
        new(source, defaultEncode, defaultDecode);

    private Action<object, Action<string>>? ExplicitEncode => _encode ?? _source?.ExplicitEncode;
    private Action<string, Action<SocketResponse?>>? ExplicitDecode => _decode ?? _source?.ExplicitDecode;

    /// <summary>
    /// The function to encode outgoing messages. Defaults to JSON
    /// </summary>
    public Action<object, Action<string>>? Encode
    {
        get => ExplicitEncode ?? _defaultEncode;
        set => _encode = value;
    }

    /// <summary>
    /// The function to decode incoming messages.
    /// </summary>
    public Action<string, Action<SocketResponse?>>? Decode
    {
        get => ExplicitDecode ?? _defaultDecode;
        set => _decode = value;
    }

    /// <summary>
    /// The Websocket Transport, for example WebSocket.
    /// </summary>
    public string Transport
    {
        get => _transport ?? _source?.Transport ?? Constants.TransportWebsocket;
        set => _transport = value;
    }

    /// <summary>
    /// The default timeout in milliseconds to trigger push timeouts.
    /// </summary>
    public TimeSpan Timeout
    {
        get => _timeout ?? _source?.Timeout ?? TimeSpan.FromMilliseconds(Constants.DefaultTimeout);
        set => _timeout = value;
    }

    /// <summary>
    /// @todo Presently unused: Limit the number of events that can be sent per second.
    /// </summary>
    public int EventsPerSecond
    {
        get => _eventsPerSecond ?? _source?.EventsPerSecond ?? 10;
        set => _eventsPerSecond = value;
    }

    /// <summary>
    /// The interval to send a heartbeat message
    /// </summary>
    public TimeSpan HeartbeatInterval
    {
        get => _heartbeatInterval ?? _source?.HeartbeatInterval ?? TimeSpan.FromSeconds(20);
        set => _heartbeatInterval = value;
    }

    /// <summary>
    /// The interval to reconnect
    /// </summary>
    public Func<int, TimeSpan> ReconnectAfterInterval
    {
        get => _reconnectAfterInterval ?? _source?.ReconnectAfterInterval ?? DefaultReconnectAfterInterval;
        set => _reconnectAfterInterval = value;
    }

    /// <summary>
    /// Request headers to be appended to the connection string.
    /// </summary>
    public readonly Dictionary<string, string> Headers;

    /// <summary>
    /// The optional params to pass when connecting
    /// </summary>
    public SocketOptionsParameters Parameters
    {
        get => _parameters ?? (_source != null ? _source.Parameters : (_parameters = new SocketOptionsParameters()));
        set => _parameters = value ?? new SocketOptionsParameters();
    }

    /// <summary>
    /// Datetime Style for JSON Deserialization of Models
    /// </summary>
    public readonly DateTimeStyles DateTimeStyles = DateTimeStyles.AdjustToUniversal;

    /// <summary>
    /// Datetime format for JSON Deserialization of Models (Postgrest style)
    /// </summary>
    public string DateTimeFormat
    {
        get => _dateTimeFormat ?? _source?.DateTimeFormat ?? DefaultDateTimeFormat;
        set => _dateTimeFormat = value;
    }

    /// <summary>
    /// When true, raw socket push and receive frames are formatted and forwarded to debug listeners.
    /// Defaults to false so attaching lifecycle or error debug handlers does not serialize or format
    /// high-rate traffic.
    /// </summary>
    public bool LogRawSocketMessages
    {
        get => _logRawSocketMessages ?? _source?.LogRawSocketMessages ?? false;
        set => _logRawSocketMessages = value;
    }

    /// <summary>
    /// When both <see cref="LogRawSocketMessages"/> and this flag are true, high-rate broadcast frames
    /// are also forwarded to debug listeners. Defaults to false so debug builds can observe control
    /// traffic (join/reply/presence) without formatting every broadcast packet.
    /// </summary>
    public bool LogBroadcastSocketMessages
    {
        get => _logBroadcastSocketMessages ?? _source?.LogBroadcastSocketMessages ?? false;
        set => _logBroadcastSocketMessages = value;
    }
}
}

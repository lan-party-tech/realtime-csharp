using Supabase.Realtime.Socket;
using System;
using System.Threading.Tasks;
using Supabase.Realtime.Models;
using static Supabase.Realtime.Constants;
namespace Supabase.Realtime.Interfaces
{
/// <summary>
/// A contract representing a realtime broadcast
/// </summary>
public interface IRealtimeBroadcast
{
    /// <summary>
    /// A delegate for broadcast events  
    /// </summary>
    delegate void BroadcastEventHandler(IRealtimeBroadcast sender, BaseBroadcast? broadcast);

    /// <summary>
    /// A delegate for raw broadcast JSON frames, invoked on the receive thread without
    /// intermediate model deserialization.
    /// </summary>
    delegate void RawBroadcastEventHandler(IRealtimeBroadcast sender, string rawJson);

    /// <summary>
    /// A delegate for raw broadcast JSON frames that also receives the channel's active
    /// subscription token so asynchronous dispatch can verify the subscription is still current.
    /// </summary>
    delegate void ScopedRawBroadcastEventHandler(IRealtimeBroadcast sender, string rawJson, object? subscriptionToken);

    /// <summary>
    /// Adds a broadcast event handler
    /// </summary>
    /// <param name="broadcastEventHandler"></param>
    void AddBroadcastEventHandler(BroadcastEventHandler broadcastEventHandler);
        
    /// <summary>
    /// Removes a broadcast event handler
    /// </summary>
    /// <param name="broadcastEventHandler"></param>
    void RemoveBroadcastEventHandler(BroadcastEventHandler broadcastEventHandler);
        
    /// <summary>
    /// Clears all broadcast event handlers
    /// </summary>
    void ClearBroadcastEventHandlers();

    /// <summary>
    /// Adds a raw broadcast event handler that receives the raw socket JSON frame.
    /// </summary>
    /// <param name="handler"></param>
    void AddRawBroadcastEventHandler(RawBroadcastEventHandler handler);

    /// <summary>
    /// Removes a raw broadcast event handler.
    /// </summary>
    /// <param name="handler"></param>
    void RemoveRawBroadcastEventHandler(RawBroadcastEventHandler handler);

    /// <summary>
    /// Clears all raw broadcast event handlers.
    /// </summary>
    void ClearRawBroadcastEventHandlers();

    /// <summary>
    /// Adds a raw broadcast event handler that receives the raw JSON frame and active subscription token.
    /// </summary>
    /// <param name="handler"></param>
    void AddScopedRawBroadcastEventHandler(ScopedRawBroadcastEventHandler handler);

    /// <summary>
    /// Removes a scoped raw broadcast event handler.
    /// </summary>
    /// <param name="handler"></param>
    void RemoveScopedRawBroadcastEventHandler(ScopedRawBroadcastEventHandler handler);

    /// <summary>
    /// Clears all scoped raw broadcast event handlers.
    /// </summary>
    void ClearScopedRawBroadcastEventHandlers();

    /// <summary>
    /// Sends a broadcast to a given event name with an arbitrary, serializable payload.
    /// </summary>
    /// <param name="broadcastEventName"></param>
    /// <param name="payload"></param>
    /// <param name="timeoutMs"></param>
    /// <returns></returns>
    Task<bool> Send(string? broadcastEventName, object payload, int timeoutMs = DefaultTimeout);

    /// <summary>
    /// True when this broadcast has raw frame listeners and no legacy typed broadcast listeners.
    /// </summary>
    internal bool UsesRawBroadcastOnly { get; }

    /// <summary>
    /// An internal trigger used for notifying event delegates.
    /// </summary>
    /// <param name="response"></param>
    internal void TriggerReceived(SocketResponse response);
}
}

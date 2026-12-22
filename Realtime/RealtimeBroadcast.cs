using System;
using System.Threading.Tasks;
using Newtonsoft.Json;
using Supabase.Realtime.Broadcast;
using Supabase.Realtime.Interfaces;
using Supabase.Realtime.Models;
using Supabase.Realtime.Socket;
using static Supabase.Realtime.Constants;
namespace Supabase.Realtime
{
    /// <summary>
    /// Represents a realtime broadcast client.
    ///
    /// Broadcast follows the publish-subscribe pattern where a client publishes messages to a channel with a unique identifier.
    /// Other clients can elect to receive the message in real-time by subscribing to the channel with the same unique identifier. If these clients are online and subscribed then they will receive the message.
    ///
    /// Broadcast works by connecting your client to the nearest Realtime server, which will communicate with other servers to relay messages to other clients.
    /// A common use-case is sharing a user's cursor position with other clients in an online game.
    /// </summary>
    /// <typeparam name="TBroadcastModel">A model representing expected payload.</typeparam>
    public class RealtimeBroadcast<TBroadcastModel> : IRealtimeBroadcast where TBroadcastModel : BaseBroadcast
    {
        private readonly RealtimeChannel _channel;
        private readonly JsonSerializerSettings _serializerSettings;

        private SocketResponse? _lastSocketResponse;

        private readonly HandlerList<IRealtimeBroadcast.BroadcastEventHandler> _broadcastEventHandlers = new();
        private readonly HandlerList<IRealtimeBroadcast.RawBroadcastEventHandler> _rawBroadcastEventHandlers = new();
        private readonly HandlerList<IRealtimeBroadcast.ScopedRawBroadcastEventHandler> _scopedRawBroadcastEventHandlers = new();

        /// <summary>
        /// The last received broadcast.
        /// </summary>
        public TBroadcastModel? Current()
        {
            var last = _lastSocketResponse;
            if (last?.Json == null) return null;

            return DeserializeBroadcastPayload(last.Json);
        }

        private TBroadcastModel? DeserializeBroadcastPayload(string json)
        {
            var obj = JsonConvert.DeserializeObject<SocketResponse<TBroadcastModel>>(json, _serializerSettings);
            return obj?.Payload;
        }

        /// <summary>
        /// Initializes a realtime broadcast helper class.
        /// </summary>
        /// <param name="channel"></param>
        /// <param name="options"></param>
        /// <param name="serializerSettings"></param>
        public RealtimeBroadcast(RealtimeChannel channel, BroadcastOptions options,
            JsonSerializerSettings serializerSettings)
        {
            _channel = channel;
            _serializerSettings = serializerSettings;
        }

        /// <summary>
        /// Adds a broadcast event listener.
        /// </summary>
        /// <param name="broadcastEventHandler"></param>
        public void AddBroadcastEventHandler(IRealtimeBroadcast.BroadcastEventHandler broadcastEventHandler) =>
            _broadcastEventHandlers.Add(broadcastEventHandler);

        /// <summary>
        /// Removes a broadcast event listener.
        /// </summary>
        /// <param name="broadcastEventHandler"></param>
        public void RemoveBroadcastEventHandler(IRealtimeBroadcast.BroadcastEventHandler broadcastEventHandler) =>
            _broadcastEventHandlers.Remove(broadcastEventHandler);

        /// <summary>
        /// Clears all broadcast event listeners
        /// </summary>
        public void ClearBroadcastEventHandlers() =>
            _broadcastEventHandlers.Clear();

        /// <summary>
        /// Adds a raw broadcast event listener that receives the raw socket JSON frame.
        /// </summary>
        /// <param name="handler"></param>
        public void AddRawBroadcastEventHandler(IRealtimeBroadcast.RawBroadcastEventHandler handler) =>
            _rawBroadcastEventHandlers.Add(handler);

        /// <summary>
        /// Removes a raw broadcast event listener.
        /// </summary>
        /// <param name="handler"></param>
        public void RemoveRawBroadcastEventHandler(IRealtimeBroadcast.RawBroadcastEventHandler handler) =>
            _rawBroadcastEventHandlers.Remove(handler);

        /// <summary>
        /// Clears all raw broadcast event listeners.
        /// </summary>
        public void ClearRawBroadcastEventHandlers() =>
            _rawBroadcastEventHandlers.Clear();

        /// <summary>
        /// Adds a raw broadcast event handler that receives the raw JSON frame and active subscription token.
        /// </summary>
        /// <param name="handler"></param>
        public void AddScopedRawBroadcastEventHandler(IRealtimeBroadcast.ScopedRawBroadcastEventHandler handler) =>
            _scopedRawBroadcastEventHandlers.Add(handler);

        /// <summary>
        /// Removes a scoped raw broadcast event handler.
        /// </summary>
        /// <param name="handler"></param>
        public void RemoveScopedRawBroadcastEventHandler(IRealtimeBroadcast.ScopedRawBroadcastEventHandler handler) =>
            _scopedRawBroadcastEventHandlers.Remove(handler);

        /// <summary>
        /// Clears all scoped raw broadcast event handlers.
        /// </summary>
        public void ClearScopedRawBroadcastEventHandlers() =>
            _scopedRawBroadcastEventHandlers.Clear();

        bool IRealtimeBroadcast.UsesRawBroadcastOnly =>
            (_rawBroadcastEventHandlers.Snapshot.Length > 0 || _scopedRawBroadcastEventHandlers.Snapshot.Length > 0)
            && _broadcastEventHandlers.Snapshot.Length == 0;

        private void NotifyBroadcastEventHandlers(
            IRealtimeBroadcast.BroadcastEventHandler[] handlers,
            string json,
            object? subscriptionToken)
        {
            if (handlers.Length == 0) return;

            // Single-listener fast path deserializes once; multiple legacy listeners each receive
            // an independent payload instance (matching base Current() per listener) so mutating
            // the payload in one listener cannot leak into subsequent listeners.
            for (var i = 0; i < handlers.Length; i++)
            {
                if (!_channel.IsSubscriptionTokenCurrent(subscriptionToken))
                    return;

                TBroadcastModel? current;
                try
                {
                    current = DeserializeBroadcastPayload(json);
                }
                catch (Exception exception)
                {
                    ReportHandlerFailure("broadcast", exception);
                    return;
                }

                // Revalidate after deserialization in case a custom converter or property setter
                // triggered a reentrant Rejoin()/Unsubscribe() while constructing the payload.
                if (!_channel.IsSubscriptionTokenCurrent(subscriptionToken))
                    return;

                try
                {
                    handlers[i].Invoke(this, current);
                }
                catch (Exception exception)
                {
                    ReportHandlerFailure("broadcast", exception);
                }
            }
        }

        private void ReportHandlerFailure(string kind, Exception exception)
        {
            try { Debugger.Instance.Log(this, $"Broadcast callback failed: {kind}", exception); }
            catch { /* A diagnostic consumer must not abort remaining listeners. */ }
        }

        /// <summary>
        /// Called by <see cref="RealtimeChannel"/> when a broadcast event is received, then parsed/typed here.
        /// </summary>
        /// <param name="response"></param>
        /// <exception cref="ArgumentException"></exception>
        void IRealtimeBroadcast.TriggerReceived(SocketResponse response)
        {
            if (response == null || response.Json == null)
                throw new ArgumentException(
                    $"Expected parsable JSON response, instead received: `{JsonConvert.SerializeObject(response)}`");

            var token = response.SubscriptionLease;
            if (!_channel.IsSubscriptionTokenCurrent(token))
                return;

            var json = response.Json;
            // Capture all listener snapshots before invoking any user callback so a listener
            // added during a reentrant Rejoin()/Subscribe() cannot receive this retired frame.
            var rawHandlers = _rawBroadcastEventHandlers.Snapshot;
            var scopedHandlers = _scopedRawBroadcastEventHandlers.Snapshot;
            var typedHandlers = _broadcastEventHandlers.Snapshot;

            _lastSocketResponse = response;

            if (rawHandlers.Length > 0)
            {
                for (var i = 0; i < rawHandlers.Length; i++)
                {
                    if (!_channel.IsSubscriptionTokenCurrent(token))
                        return;

                    try
                    {
                        rawHandlers[i].Invoke(this, json);
                    }
                    catch (Exception exception)
                    {
                        ReportHandlerFailure("raw", exception);
                    }
                }
            }

            if (scopedHandlers.Length > 0)
            {
                for (var i = 0; i < scopedHandlers.Length; i++)
                {
                    if (!_channel.IsSubscriptionTokenCurrent(token))
                        return;

                    try
                    {
                        scopedHandlers[i].Invoke(this, json, token);
                    }
                    catch (Exception exception)
                    {
                        ReportHandlerFailure("raw", exception);
                    }
                }
            }

            NotifyBroadcastEventHandlers(typedHandlers, json, token);
        }

        /// <summary>
        /// Broadcasts an arbitrary payload
        /// </summary>
        /// <param name="broadcastEventName"></param>
        /// <param name="payload"></param>
        /// <param name="timeoutMs"></param>
        public Task<bool> Send(string? broadcastEventName, object payload, int timeoutMs = 10000)
        {
            if (payload is BaseBroadcast baseBroadcast && string.IsNullOrEmpty(baseBroadcast.Event))
                baseBroadcast.Event = broadcastEventName;

            return _channel.Send(ChannelEventName.Broadcast, broadcastEventName, payload, timeoutMs);
        }
    }
}

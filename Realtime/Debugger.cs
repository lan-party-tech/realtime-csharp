using System;
using Supabase.Realtime.Exceptions;
using Supabase.Realtime.Interfaces;
namespace Supabase.Realtime
{
/// <summary>
/// A Singleton used for debug notifications
/// </summary>
internal class Debugger : IRealtimeDebugger
{
    /// <summary>
    /// Returns the Singleton Instance.
    /// </summary>
    public static Debugger Instance { get; } = new Debugger();

    private Debugger()
    {
    }

    private readonly HandlerList<IRealtimeDebugger.DebugEventHandler> _debugListeners = new();

    /// <summary>
    /// True when at least one debug listener is registered.
    /// </summary>
    public bool HasDebugHandlers => _debugListeners.Snapshot.Length > 0;

    /// <summary>
    /// Adds a debug listener
    /// </summary>
    /// <param name="handler"></param>
    public void AddDebugHandler(IRealtimeDebugger.DebugEventHandler handler) =>
        _debugListeners.Add(handler);

    /// <summary>
    /// Removes a debug handler.
    /// </summary>
    /// <param name="handler"></param>
    public void RemoveDebugHandler(IRealtimeDebugger.DebugEventHandler handler) =>
        _debugListeners.Remove(handler);

    /// <summary>
    /// Clears debug handlers.
    /// </summary>
    public void ClearDebugHandlers() =>
        _debugListeners.Clear();

    /// <summary>
    /// Notifies debug listeners, isolating listener exceptions so diagnostic logging
    /// can never interrupt transport or heartbeat recovery.
    /// </summary>
    /// <param name="sender"></param>
    /// <param name="message"></param>
    /// <param name="exception"></param>
    public void Log(object sender, string message, Exception? exception = null)
    {
        foreach (var l in _debugListeners.Snapshot)
        {
            try { l.Invoke(sender, message, exception); }
            catch { /* Isolate diagnostic listener exceptions from transport recovery. */ }
        }
    }

    /// <summary>
    /// Formats and notifies debug listeners only when at least one listener is registered,
    /// isolating factory and listener exceptions from callers.
    /// </summary>
    /// <param name="sender"></param>
    /// <param name="messageFactory"></param>
    /// <param name="exception"></param>
    public void Log(object sender, Func<string> messageFactory, Exception? exception = null)
    {
        var snapshot = _debugListeners.Snapshot;
        if (snapshot.Length == 0) return;

        string message;
        try { message = messageFactory(); }
        catch { return; }

        foreach (var l in snapshot)
        {
            try { l.Invoke(sender, message, exception); }
            catch { /* Isolate diagnostic listener exceptions from transport recovery. */ }
        }
    }
}
}

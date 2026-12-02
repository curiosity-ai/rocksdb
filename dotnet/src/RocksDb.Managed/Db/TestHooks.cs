using System.Collections.Concurrent;
using System.Diagnostics;

namespace RocksDb.Managed.Db;

/// <summary>
/// Named callbacks invoked at interesting points of the DB implementation, for tests that need to pause a background
/// job or inject a failure at a precise interleaving. A lite port of the TEST_SYNC_POINT / SyncPoint mechanism
/// (test_util/sync_point.h): calls are compiled only in DEBUG builds, so release builds pay nothing.
/// Hook names follow upstream's "Class::Method:Point" style.
/// </summary>
internal static class TestHooks
{
#if DEBUG
    private static readonly ConcurrentDictionary<string, Action> s_hooks = new(StringComparer.Ordinal);
    private static volatile bool s_any;
#endif

    /// <summary>Installs (or with null removes) the callback for <paramref name="name"/>. DEBUG builds only.</summary>
    public static void Set(string name, Action? callback)
    {
#if DEBUG
        if (callback is null) s_hooks.TryRemove(name, out _);
        else s_hooks[name] = callback;
        s_any = !s_hooks.IsEmpty;
#endif
    }

    /// <summary>Removes every callback.</summary>
    public static void ClearAll()
    {
#if DEBUG
        s_hooks.Clear();
        s_any = false;
        s_spanHooks.Clear();
        s_anySpan = false;
        s_intHooks.Clear();
        s_anyInt = false;
#endif
    }

    /// <summary>Whether a callback is installed for <paramref name="name"/> (always false in release builds).</summary>
    public static bool IsSet(string name)
    {
#if DEBUG
        return s_any && s_hooks.ContainsKey(name);
#else
        return false;
#endif
    }

    /// <summary>Runs the callback registered for <paramref name="name"/>, if any (TEST_SYNC_POINT).</summary>
    [Conditional("DEBUG")]
    public static void Invoke(string name)
    {
#if DEBUG
        if (s_any && s_hooks.TryGetValue(name, out Action? a)) a();
#endif
    }

    /// <summary>A callback that may inspect or modify bytes (TEST_SYNC_POINT_CALLBACK with a Slice / buffer argument).</summary>
    public delegate void SpanCallback(Span<byte> data);

#if DEBUG
    private static readonly ConcurrentDictionary<string, SpanCallback> s_spanHooks = new(StringComparer.Ordinal);
    private static volatile bool s_anySpan;
#endif

    /// <summary>Installs (or with null removes) the span callback for <paramref name="name"/>. DEBUG builds only.</summary>
    public static void SetSpan(string name, SpanCallback? callback)
    {
#if DEBUG
        if (callback is null) s_spanHooks.TryRemove(name, out _);
        else s_spanHooks[name] = callback;
        s_anySpan = !s_spanHooks.IsEmpty;
#endif
    }

    /// <summary>Runs the span callback registered for <paramref name="name"/>, if any (TEST_SYNC_POINT_CALLBACK).</summary>
    [Conditional("DEBUG")]
    public static void InvokeSpan(string name, Span<byte> data)
    {
#if DEBUG
        if (s_anySpan && s_spanHooks.TryGetValue(name, out SpanCallback? a)) a(data);
#endif
    }

    /// <summary>A callback that may inspect or modify an integer (TEST_SYNC_POINT_CALLBACK with a size_t* argument).</summary>
    public delegate void IntCallback(ref int value);

#if DEBUG
    private static readonly ConcurrentDictionary<string, IntCallback> s_intHooks = new(StringComparer.Ordinal);
    private static volatile bool s_anyInt;
#endif

    /// <summary>Installs (or with null removes) the integer callback for <paramref name="name"/>. DEBUG builds only.</summary>
    public static void SetInt(string name, IntCallback? callback)
    {
#if DEBUG
        if (callback is null) s_intHooks.TryRemove(name, out _);
        else s_intHooks[name] = callback;
        s_anyInt = !s_intHooks.IsEmpty;
#endif
    }

    /// <summary>Runs the integer callback registered for <paramref name="name"/>, if any (TEST_SYNC_POINT_CALLBACK).</summary>
    [Conditional("DEBUG")]
    public static void InvokeInt(string name, ref int value)
    {
#if DEBUG
        if (s_anyInt && s_intHooks.TryGetValue(name, out IntCallback? a)) a(ref value);
#endif
    }
}

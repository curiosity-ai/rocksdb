using RocksDb.Managed;
using System.Net;
using System.Net.Sockets;

namespace RocksDb.Managed.Cloud.Soak;

/// <summary>
/// A TCP proxy that injects network faults between a client and its upstream: added latency per chunk, connection
/// resets on the way up (the request never arrives) or on the way down (the server applied the request but the client
/// never hears so: an indeterminate outcome), blackholes (connections accepted, nothing forwarded: the client times
/// out) and refused connections. Settings can change at any time and apply to new chunks on existing connections.
/// </summary>
internal sealed class ChaosProxy : IAsyncDisposable
{
    private readonly TcpListener _listener;
    private readonly IPEndPoint _upstream;
    private readonly CancellationTokenSource _stop = new();
    private readonly HashSet<(Socket, Socket)> _active = new();

    /// <summary>
    /// At most this many client connections at once, counting those still connecting upstream; more are closed at once.
    /// Without a bound, clients that time out and retry against a slow upstream pile up half-open pairs until the
    /// process runs out of file descriptors, and then the proxy (or the runtime itself) fails.
    /// </summary>
    public const int MaxConnections = 256;

    /// <summary>How long a new connection may take to reach the upstream before it is closed.</summary>
    private static readonly TimeSpan UpstreamConnectTimeout = TimeSpan.FromSeconds(5);

    /// <summary>A pending accept is cancelled and issued again after this long (a fresh accept tries the queue at once).</summary>
    private static readonly TimeSpan AcceptRetryInterval = TimeSpan.FromSeconds(2);

    private int _open;

    /// <summary>Client connections open now (connecting upstream or being forwarded).</summary>
    public int ActiveConnections => Volatile.Read(ref _open);

    /// <summary>Connections closed at once because <see cref="MaxConnections"/> were open.</summary>
    public long RefusedOverLimit;
    private readonly Lock _lock = new();
    private readonly Task _accept;

    public ChaosProxy(string name, IPEndPoint upstream, int listenPort)
    {
        Name = name;
        _upstream = upstream;
        _listener = new TcpListener(IPAddress.Loopback, listenPort);
        _listener.Start(256);
        _accept = Task.Run(AcceptLoopAsync);
    }

    public string Name { get; }

    public int Port => ((IPEndPoint)_listener.LocalEndpoint).Port;

    /// <summary>Added delay per forwarded chunk, plus up to <see cref="JitterMs"/>.</summary>
    public volatile int LatencyMs;
    public volatile int JitterMs;

    /// <summary>Probability (0..1) that a client-to-upstream chunk resets the connection instead of being forwarded.</summary>
    public double ResetUpProbability;

    /// <summary>Probability (0..1) that an upstream-to-client chunk resets the connection (after the upstream acted).</summary>
    public double ResetDownProbability;

    /// <summary>Accept connections but forward nothing (clients hang until their timeouts).</summary>
    public volatile bool Blackhole;

    /// <summary>Refuse new connections (closed at once).</summary>
    public volatile bool Refuse;

    public long Connections, ResetsInjected, AcceptErrors;

    /// <summary>The last exception the accept loop survived, for the progress log.</summary>
    public volatile string? LastAcceptError;

    public void Clear()
    {
        LatencyMs = 0;
        JitterMs = 0;
        Volatile.Write(ref ResetUpProbability, 0);
        Volatile.Write(ref ResetDownProbability, 0);
        Blackhole = false;
        Refuse = false;
    }

    /// <summary>Cuts every open connection (RST).</summary>
    public void ResetAll()
    {
        (Socket, Socket)[] all;
        lock (_lock) all = [.. _active];
        foreach ((Socket a, Socket b) in all)
        {
            Abort(a);
            Abort(b);
        }
    }

    private static void Abort(Socket s)
    {
        try
        {
            s.LingerState = new LingerOption(true, 0);
            s.Close();
        }
        catch (Exception)
        {
        }
    }

    private async Task AcceptLoopAsync()
    {
        var attempt = CancellationTokenSource.CreateLinkedTokenSource(_stop.Token);
        while (!_stop.IsCancellationRequested)
        {
            Socket client;
            try
            {
                if (!attempt.TryReset())
                {
                    attempt.Dispose();
                    attempt = CancellationTokenSource.CreateLinkedTokenSource(_stop.Token);
                }
                attempt.CancelAfter(AcceptRetryInterval);
                client = await _listener.AcceptSocketAsync(attempt.Token).ConfigureAwait(false);
            }
            catch (Exception) when (_stop.IsCancellationRequested)
            {
                attempt.Dispose();
                return;
            }
            catch (OperationCanceledException)
            {
                // Nothing to accept for a while (or the pending accept was lost after an accept error): ask again.
                continue;
            }
            catch (Exception e)
            {
                // Never let the loop die: a dead accept loop leaves the port listening with a full backlog, which looks
                // like a permanent outage to the clients.
                Interlocked.Increment(ref AcceptErrors);
                LastAcceptError = e.GetType().Name + ": " + e.Message;
                await Task.Delay(10).ConfigureAwait(false);
                continue;
            }
            try
            {
                Interlocked.Increment(ref Connections);
                if (Refuse)
                {
                    Abort(client);
                    continue;
                }
                if (Interlocked.Increment(ref _open) > MaxConnections)
                {
                    Interlocked.Decrement(ref _open);
                    Interlocked.Increment(ref RefusedOverLimit);
                    Abort(client);
                    continue;
                }
                _ = Task.Run(() => ServeAsync(client));
            }
            catch (Exception e)
            {
                Interlocked.Increment(ref AcceptErrors);
                LastAcceptError = e.GetType().Name + ": " + e.Message;
                Abort(client);
            }
        }
        attempt.Dispose();
    }

    private async Task ServeAsync(Socket client)
    {
        try
        {
            await ForwardAsync(client).ConfigureAwait(false);
        }
        finally
        {
            Interlocked.Decrement(ref _open);
        }
    }

    private async Task ForwardAsync(Socket client)
    {
        var upstream = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        try
        {
            client.NoDelay = true;
            using var connect = CancellationTokenSource.CreateLinkedTokenSource(_stop.Token);
            connect.CancelAfter(UpstreamConnectTimeout);
            await upstream.ConnectAsync(_upstream, connect.Token).ConfigureAwait(false);
        }
        catch (Exception)
        {
            Abort(client);
            upstream.Dispose();
            return;
        }
        (Socket, Socket) pair = (client, upstream);
        lock (_lock) _active.Add(pair);
        bool clean = false;
        try
        {
            // Both directions run to their end: a peer that closes after its response (an HTTP server answering with
            // "Connection: close") only half-closes the pair, and the bytes still in flight must reach the other side.
            // A pump that fails (an injected reset, a dead socket) aborts both sockets, which ends the other pump too.
            Task<bool> up = PumpAsync(client, upstream, toUpstream: true);
            Task<bool> down = PumpAsync(upstream, client, toUpstream: false);
            clean = await up.ConfigureAwait(false) & await down.ConfigureAwait(false);
        }
        finally
        {
            lock (_lock) _active.Remove(pair);
            if (clean)
            {
                // Graceful: an abortive close (RST) here would discard data the kernel has not yet delivered.
                client.Dispose();
                upstream.Dispose();
            }
            else
            {
                Abort(client);
                Abort(upstream);
            }
        }
    }

    /// <summary>Copies <paramref name="from"/> to <paramref name="to"/> until <paramref name="from"/> closes; returns false (after
    /// aborting both sockets) when the copy ended any other way.</summary>
    private async Task<bool> PumpAsync(Socket from, Socket to, bool toUpstream)
    {
        // Pooled: connections churn constantly under the injected resets, and a fresh buffer per connection and direction
        // ends up as old-generation garbage that inflates the orchestrator's heap.
        byte[] buffer = RocksArrayPool<byte>.Shared.Rent(16 * 1024);
        try
        {
            while (!_stop.IsCancellationRequested)
            {
                int n = await from.ReceiveAsync(buffer, SocketFlags.None, _stop.Token).ConfigureAwait(false);
                if (n == 0)
                {
                    to.Shutdown(SocketShutdown.Send);
                    return true;
                }
                while (Blackhole && !_stop.IsCancellationRequested) await Task.Delay(100, _stop.Token).ConfigureAwait(false);
                double p = Volatile.Read(ref toUpstream ? ref ResetUpProbability : ref ResetDownProbability);
                if (p > 0 && Random.Shared.NextDouble() < p)
                {
                    Interlocked.Increment(ref ResetsInjected);
                    Abort(from);
                    Abort(to);
                    return false;
                }
                int latency = LatencyMs;
                int jitter = JitterMs;
                if (latency > 0 || jitter > 0) await Task.Delay(latency + (jitter > 0 ? Random.Shared.Next(jitter) : 0), _stop.Token).ConfigureAwait(false);
                int sent = 0;
                while (sent < n) sent += await to.SendAsync(buffer.AsMemory(sent, n - sent), SocketFlags.None, _stop.Token).ConfigureAwait(false);
            }
        }
        catch (Exception)
        {
            // Connection gone: make sure the other direction ends too.
            Abort(from);
            Abort(to);
        }
        finally
        {
            RocksArrayPool<byte>.Shared.Return(buffer); // every receive and send on it has completed
        }
        return false; // stopped
    }

    public async ValueTask DisposeAsync()
    {
        await _stop.CancelAsync().ConfigureAwait(false);
        _listener.Stop();
        ResetAll();
        try
        {
            await _accept.ConfigureAwait(false);
        }
        catch (Exception)
        {
        }
    }
}

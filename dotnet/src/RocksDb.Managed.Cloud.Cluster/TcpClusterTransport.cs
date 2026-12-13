using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using System.Text;

namespace RocksDb.Managed.Cloud.Cluster;

/// <summary>
/// A plain TCP transport for the cluster protocol: length-prefixed binary frames, one request at a time per connection.
/// <see cref="TcpClusterServer"/> serves a node's handlers; <see cref="TcpClusterNetwork"/> is the client side. Message
/// types from 100 up are passed to an application handler, so the same port can carry an application protocol.
/// </summary>
/// <remarks>
/// Frame: <c>int32 length (LE, of what follows) | byte type | payload</c>. Response: <c>int32 length | byte status
/// (0 ok, 1 error) | payload or UTF-8 error message</c>. No authentication or encryption: run it on a private network,
/// or implement <see cref="IClusterNetwork"/> over an authenticated channel (e.g. gRPC with mTLS).
/// </remarks>
public static class TcpClusterProtocol
{
    internal const byte AppendWal = 1, Prepare = 2, ReadWal = 3;

    /// <summary>The first message type handed to the application handler.</summary>
    public const byte FirstApplicationType = 100;

    /// <summary>Largest accepted frame.</summary>
    public const int MaxFrame = 64 << 20;

    internal static async ValueTask WriteFrameAsync(Stream s, byte typeOrStatus, ReadOnlyMemory<byte> payload, CancellationToken ct)
    {
        byte[] header = new byte[5];
        BinaryPrimitives.WriteInt32LittleEndian(header, payload.Length + 1);
        header[4] = typeOrStatus;
        await s.WriteAsync(header, ct).ConfigureAwait(false);
        if (!payload.IsEmpty) await s.WriteAsync(payload, ct).ConfigureAwait(false);
        await s.FlushAsync(ct).ConfigureAwait(false);
    }

    internal static async ValueTask<(byte Type, byte[] Payload)?> ReadFrameAsync(Stream s, CancellationToken ct)
    {
        byte[] header = new byte[5];
        int got = 0;
        while (got < header.Length)
        {
            int n = await s.ReadAsync(header.AsMemory(got), ct).ConfigureAwait(false);
            if (n == 0)
            {
                if (got == 0) return null;
                throw new IOException("connection closed inside a frame header");
            }
            got += n;
        }
        int length = BinaryPrimitives.ReadInt32LittleEndian(header);
        if (length < 1 || length > MaxFrame) throw new IOException("bad frame length " + length);
        byte[] payload = new byte[length - 1];
        await s.ReadExactlyAsync(payload, ct).ConfigureAwait(false);
        return (header[4], payload);
    }

    /// <summary>Little-endian writer for payloads.</summary>
    public sealed class Writer
    {
        private readonly MemoryStream _ms = new();
        private readonly byte[] _tmp = new byte[8];

        /// <summary>Appends a byte.</summary>
        public Writer U8(byte v) { _ms.WriteByte(v); return this; }
        /// <summary>Appends a 32-bit integer.</summary>
        public Writer I32(int v) { BinaryPrimitives.WriteInt32LittleEndian(_tmp, v); _ms.Write(_tmp, 0, 4); return this; }
        /// <summary>Appends a 64-bit integer.</summary>
        public Writer I64(long v) { BinaryPrimitives.WriteInt64LittleEndian(_tmp, v); _ms.Write(_tmp, 0, 8); return this; }
        /// <summary>Appends an unsigned 64-bit integer.</summary>
        public Writer U64(ulong v) { BinaryPrimitives.WriteUInt64LittleEndian(_tmp, v); _ms.Write(_tmp, 0, 8); return this; }
        /// <summary>Appends length-prefixed bytes.</summary>
        public Writer Bytes(ReadOnlySpan<byte> v) { I32(v.Length); _ms.Write(v); return this; }
        /// <summary>Appends a length-prefixed UTF-8 string.</summary>
        public Writer Str(string v) => Bytes(Encoding.UTF8.GetBytes(v));
        /// <summary>The payload.</summary>
        public byte[] ToArray() => _ms.ToArray();
    }

    /// <summary>Little-endian reader for payloads.</summary>
    public ref struct Reader(ReadOnlySpan<byte> data)
    {
        private readonly ReadOnlySpan<byte> _data = data;
        private int _pos;

        /// <summary>Reads a byte.</summary>
        public byte U8() => _data[_pos++];
        /// <summary>Reads a 32-bit integer.</summary>
        public int I32() { int v = BinaryPrimitives.ReadInt32LittleEndian(_data[_pos..]); _pos += 4; return v; }
        /// <summary>Reads a 64-bit integer.</summary>
        public long I64() { long v = BinaryPrimitives.ReadInt64LittleEndian(_data[_pos..]); _pos += 8; return v; }
        /// <summary>Reads an unsigned 64-bit integer.</summary>
        public ulong U64() { ulong v = BinaryPrimitives.ReadUInt64LittleEndian(_data[_pos..]); _pos += 8; return v; }
        /// <summary>Reads length-prefixed bytes.</summary>
        public ReadOnlySpan<byte> Bytes()
        {
            int n = I32();
            if (n < 0 || n > _data.Length - _pos) throw new IOException("bad length in frame");
            ReadOnlySpan<byte> v = _data.Slice(_pos, n);
            _pos += n;
            return v;
        }
        /// <summary>Reads a length-prefixed UTF-8 string.</summary>
        public string Str() => Encoding.UTF8.GetString(Bytes());
    }
}

/// <summary>Serves one node's cluster handlers (and optionally an application protocol) on a TCP port.</summary>
public sealed class TcpClusterServer : IAsyncDisposable
{
    private readonly TcpListener _listener;
    private readonly CancellationTokenSource _stop = new();
    private readonly Func<byte, byte[], CancellationToken, ValueTask<byte[]>>? _application;
    private readonly Task _accept;
    private CloudClusterNode? _node;

    /// <summary>Starts listening on <paramref name="endpoint"/> (port 0 picks a free port, see <see cref="EndPoint"/>).</summary>
    /// <param name="endpoint">Where to listen.</param>
    /// <param name="application">Handler for message types from <see cref="TcpClusterProtocol.FirstApplicationType"/> up; null
    /// refuses them.</param>
    public TcpClusterServer(IPEndPoint endpoint, Func<byte, byte[], CancellationToken, ValueTask<byte[]>>? application)
    {
        _application = application;
        _listener = new TcpListener(endpoint);
        _listener.Start(64);
        _accept = Task.Run(AcceptLoopAsync);
    }

    /// <summary>The bound endpoint.</summary>
    public IPEndPoint EndPoint => (IPEndPoint)_listener.LocalEndpoint;

    /// <summary>
    /// Routes cluster calls to <paramref name="node"/>. The server is usually started first (its address goes into the
    /// other members' configuration); calls that arrive before this fail and are retried by the caller.
    /// </summary>
    public void Attach(CloudClusterNode node) => Volatile.Write(ref _node, node);

    /// <summary>A pending accept is cancelled and issued again after this long.</summary>
    private static readonly TimeSpan AcceptRetryInterval = TimeSpan.FromSeconds(2);

    private async Task AcceptLoopAsync()
    {
        var attempt = CancellationTokenSource.CreateLinkedTokenSource(_stop.Token);
        while (!_stop.IsCancellationRequested)
        {
            TcpClient client;
            try
            {
                if (!attempt.TryReset())
                {
                    attempt.Dispose();
                    attempt = CancellationTokenSource.CreateLinkedTokenSource(_stop.Token);
                }
                attempt.CancelAfter(AcceptRetryInterval);
                client = await _listener.AcceptTcpClientAsync(attempt.Token).ConfigureAwait(false);
            }
            catch (Exception) when (_stop.IsCancellationRequested)
            {
                attempt.Dispose();
                return;
            }
            catch (OperationCanceledException)
            {
                // A pending accept is re-issued periodically: a fresh accept tries the queue at once, so connections
                // queued while an earlier accept failed (descriptor exhaustion) are served even if no new one arrives.
                continue;
            }
            catch (Exception)
            {
                // Keep accepting whatever went wrong with one connection (aborted handshakes, descriptor exhaustion):
                // a dead accept loop would leave the port listening with nobody serving it.
                await Task.Delay(10).ConfigureAwait(false);
                continue;
            }
            _ = Task.Run(() => ServeAsync(client));
        }
        attempt.Dispose();
    }

    private async Task ServeAsync(TcpClient client)
    {
        using (client)
        {
            try
            {
                client.NoDelay = true;
                NetworkStream s = client.GetStream();
                while (!_stop.IsCancellationRequested)
                {
                    (byte Type, byte[] Payload)? frame = await TcpClusterProtocol.ReadFrameAsync(s, _stop.Token).ConfigureAwait(false);
                    if (frame is null) return;
                    byte status = 0;
                    byte[] response;
                    try
                    {
                        response = await DispatchAsync(frame.Value.Type, frame.Value.Payload, _stop.Token).ConfigureAwait(false);
                    }
                    catch (Exception e) when (e is not OperationCanceledException || !_stop.IsCancellationRequested)
                    {
                        status = 1;
                        response = Encoding.UTF8.GetBytes(e.GetType().Name + ": " + e.Message);
                    }
                    await TcpClusterProtocol.WriteFrameAsync(s, status, response, _stop.Token).ConfigureAwait(false);
                }
            }
            catch (Exception)
            {
                // connection dropped
            }
        }
    }

    private async ValueTask<byte[]> DispatchAsync(byte type, byte[] payload, CancellationToken ct)
    {
        if (type >= TcpClusterProtocol.FirstApplicationType)
        {
            if (_application is null) throw new InvalidOperationException("no application protocol on this port");
            return await _application(type, payload, ct).ConfigureAwait(false);
        }
        CloudClusterNode node = Volatile.Read(ref _node) ?? throw new InvalidOperationException("node not started yet");
        switch (type)
        {
            case TcpClusterProtocol.AppendWal:
            {
                AppendWalRequest req = DecodeAppend(payload);
                AppendWalResponse r = await node.HandleAppendWalAsync(req, ct).ConfigureAwait(false);
                return new TcpClusterProtocol.Writer().U8(r.Accepted ? (byte)1 : (byte)0).U64(r.Term).I64(r.Size).ToArray();
            }
            case TcpClusterProtocol.Prepare:
            {
                var rd = new TcpClusterProtocol.Reader(payload);
                var req = new PrepareRequest(rd.U64(), rd.Str());
                PrepareResponse r = await node.HandlePrepareAsync(req, ct).ConfigureAwait(false);
                var w = new TcpClusterProtocol.Writer().U8(r.Promised ? (byte)1 : (byte)0).U64(r.Term).U64(r.WalTerm).I32(r.Files.Length);
                foreach (WalFileState f in r.Files) w.U64(f.LogNumber).I64(f.Size);
                return w.ToArray();
            }
            case TcpClusterProtocol.ReadWal:
            {
                var rd = new TcpClusterProtocol.Reader(payload);
                var req = new ReadWalRequest(rd.U64(), rd.I64(), rd.I32());
                ReadWalResponse r = await node.HandleReadWalAsync(req, ct).ConfigureAwait(false);
                return r.Data;
            }
            default:
                throw new InvalidOperationException("unknown message type " + type);
        }
    }

    private static AppendWalRequest DecodeAppend(byte[] payload)
    {
        var rd = new TcpClusterProtocol.Reader(payload);
        ulong term = rd.U64();
        string leader = rd.Str();
        ulong log = rd.U64();
        long offset = rd.I64();
        ulong oldest = rd.U64();
        byte[] data = rd.Bytes().ToArray();
        return new AppendWalRequest(term, leader, log, offset, data, oldest);
    }

    /// <summary>Stops listening and closes connections.</summary>
    public async ValueTask DisposeAsync()
    {
        await _stop.CancelAsync().ConfigureAwait(false);
        _listener.Stop();
        try
        {
            await _accept.ConfigureAwait(false);
        }
        catch (Exception)
        {
        }
    }
}

/// <summary>Client side of the TCP transport: one connection per member, re-established after any failure.</summary>
public sealed class TcpClusterNetwork : IClusterNetwork, IDisposable
{
    private readonly Dictionary<string, Peer> _peers = new(StringComparer.Ordinal);

    /// <summary>Creates the network from member id to "host:port".</summary>
    /// <param name="endpoints">Every other member's address.</param>
    /// <param name="requestTimeout">A call that does not complete in this time fails and its connection is dropped.</param>
    public TcpClusterNetwork(IReadOnlyDictionary<string, string> endpoints, TimeSpan requestTimeout)
    {
        ArgumentNullException.ThrowIfNull(endpoints);
        foreach (KeyValuePair<string, string> kv in endpoints) _peers[kv.Key] = new Peer(kv.Value, requestTimeout);
    }

    /// <inheritdoc/>
    public IClusterPeerClient GetClient(string nodeId) =>
        _peers.TryGetValue(nodeId, out Peer? p) ? p : throw new ArgumentException("unknown member " + nodeId, nameof(nodeId));

    /// <summary>Sends an application message (type from <see cref="TcpClusterProtocol.FirstApplicationType"/> up) to a member.</summary>
    public ValueTask<byte[]> CallAsync(string nodeId, byte type, byte[] payload, CancellationToken cancellationToken) =>
        ((Peer)GetClient(nodeId)).CallAsync(type, payload, cancellationToken);

    /// <summary>Closes all connections.</summary>
    public void Dispose()
    {
        foreach (Peer p in _peers.Values) p.Dispose();
    }

    /// <summary>A connection to one address (also usable on its own for application calls).</summary>
    public sealed class Peer : IClusterPeerClient, IDisposable
    {
        private readonly string _host;
        private readonly int _port;
        private readonly TimeSpan _timeout;
        private readonly SemaphoreSlim _lock = new(1, 1);
        private TcpClient? _client;
        private NetworkStream? _stream;

        /// <summary>Creates a client for "host:port".</summary>
        public Peer(string address, TimeSpan requestTimeout)
        {
            int colon = address.LastIndexOf(':');
            if (colon <= 0) throw new ArgumentException("expected host:port, got " + address, nameof(address));
            _host = address[..colon];
            _port = int.Parse(address.AsSpan(colon + 1), System.Globalization.CultureInfo.InvariantCulture);
            _timeout = requestTimeout;
        }

        /// <summary>One request/response exchange.</summary>
        public async ValueTask<byte[]> CallAsync(byte type, byte[] payload, CancellationToken ct)
        {
            await _lock.WaitAsync(ct).ConfigureAwait(false);
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
            timeout.CancelAfter(_timeout);
            try
            {
                if (_stream is null)
                {
                    var c = new TcpClient { NoDelay = true };
                    try
                    {
                        await c.ConnectAsync(_host, _port, timeout.Token).ConfigureAwait(false);
                    }
                    catch
                    {
                        c.Dispose();
                        throw;
                    }
                    _client = c;
                    _stream = c.GetStream();
                }
                await TcpClusterProtocol.WriteFrameAsync(_stream, type, payload, timeout.Token).ConfigureAwait(false);
                (byte Status, byte[] Payload)? r = await TcpClusterProtocol.ReadFrameAsync(_stream, timeout.Token).ConfigureAwait(false);
                if (r is null) throw new IOException("connection closed by " + _host + ":" + _port);
                if (r.Value.Status != 0) throw new IOException("remote error from " + _host + ":" + _port + ": " + Encoding.UTF8.GetString(r.Value.Payload));
                return r.Value.Payload;
            }
            catch (Exception e)
            {
                Drop();
                if (e is OperationCanceledException && !ct.IsCancellationRequested) throw new TimeoutException("no answer from " + _host + ":" + _port + " within " + _timeout, e);
                throw;
            }
            finally
            {
                _lock.Release();
            }
        }

        private void Drop()
        {
            _stream?.Dispose();
            _client?.Dispose();
            _stream = null;
            _client = null;
        }

        /// <inheritdoc/>
        public async ValueTask<AppendWalResponse> AppendWalAsync(AppendWalRequest request, CancellationToken cancellationToken)
        {
            byte[] payload = new TcpClusterProtocol.Writer().U64(request.Term).Str(request.LeaderId).U64(request.LogNumber).I64(request.Offset)
                .U64(request.OldestLiveLog).Bytes(request.Data.Span).ToArray();
            byte[] r = await CallAsync(TcpClusterProtocol.AppendWal, payload, cancellationToken).ConfigureAwait(false);
            var rd = new TcpClusterProtocol.Reader(r);
            return new AppendWalResponse(rd.U8() != 0, rd.U64(), rd.I64());
        }

        /// <inheritdoc/>
        public async ValueTask<PrepareResponse> PrepareAsync(PrepareRequest request, CancellationToken cancellationToken)
        {
            byte[] r = await CallAsync(TcpClusterProtocol.Prepare, new TcpClusterProtocol.Writer().U64(request.Term).Str(request.CandidateId).ToArray(),
                cancellationToken).ConfigureAwait(false);
            return DecodePrepare(r);
        }

        private static PrepareResponse DecodePrepare(byte[] r)
        {
            var rd = new TcpClusterProtocol.Reader(r);
            bool promised = rd.U8() != 0;
            ulong term = rd.U64();
            ulong walTerm = rd.U64();
            int n = rd.I32();
            if (n < 0 || n > 1_000_000) throw new IOException("bad WAL file count");
            var files = new WalFileState[n];
            for (int i = 0; i < n; i++) files[i] = new WalFileState(rd.U64(), rd.I64());
            return new PrepareResponse(promised, term, walTerm, files);
        }

        /// <inheritdoc/>
        public async ValueTask<ReadWalResponse> ReadWalAsync(ReadWalRequest request, CancellationToken cancellationToken)
        {
            byte[] r = await CallAsync(TcpClusterProtocol.ReadWal,
                new TcpClusterProtocol.Writer().U64(request.LogNumber).I64(request.Offset).I32(request.MaxBytes).ToArray(), cancellationToken).ConfigureAwait(false);
            return new ReadWalResponse(r);
        }

        /// <inheritdoc/>
        public void Dispose()
        {
            Drop();
            _lock.Dispose();
        }
    }
}

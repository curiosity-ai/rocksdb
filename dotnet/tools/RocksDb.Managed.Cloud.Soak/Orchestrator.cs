using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Text;
using System.Text.Json;
using RocksDb.Managed.Cloud.Cluster;

namespace RocksDb.Managed.Cloud.Soak;

/// <summary>
/// <c>soak run --provider s3|azure|gcs --duration 4h --base-port 20000 --out dir</c>: runs a 3-node cluster against the
/// provider's emulator for the given time under a checked workload and continuous faults, then verifies and reports.
/// </summary>
internal sealed class Orchestrator
{
    private const int Nodes = 3;
    private const int Writers = 4;
    private const int KeysPerWriter = 2000;

    private readonly string _provider;
    private readonly TimeSpan _duration;
    private readonly int _base;
    private readonly string _out;
    private readonly string _prefix;
    private readonly int _leaseMs;
    private readonly Random _rng;
    private readonly int _seed;
    private readonly string[] _ids = ["n0", "n1", "n2"];
    private readonly NodeProc[] _nodes = new NodeProc[Nodes];
    private readonly ChaosProxy[] _storeProxies = new ChaosProxy[Nodes];
    private ChaosProxy? _gcsUploadProxy;
    private readonly ChaosProxy[,] _peerProxies = new ChaosProxy[Nodes, Nodes];
    private readonly TcpClusterNetwork.Peer[] _clients = new TcpClusterNetwork.Peer[Nodes];
    private readonly KeyModel[] _model = new KeyModel[Writers * KeysPerWriter];
    private readonly long[] _issued = new long[Writers];
    private Process? _emulator;
    private readonly SoakLog _log;
    private readonly CancellationTokenSource _stopWorkload = new();
    private volatile bool _finalPhase;

    // counters
    private long _ok, _uncertain, _rejected, _transportErrors, _readChecks, _followerChecks, _violations, _staleRetries;
    private long _lastOkTicks = Environment.TickCount64, _maxGapMs;
    private readonly Dictionary<string, int> _events = new();
    private readonly List<string> _violationLog = new();
    private ulong _maxTerm;
    private int _leaderChanges;
    private string? _lastLeader;

    private sealed class NodeProc
    {
        public Process? Process;
        public string[] Args = [];
        public string OutPath = "";
        public FileStream? Out;
        public readonly Lock OutLock = new();
        public Task[] Pumps = [];
    }

    /// <summary>Per key: every value it may hold now (null = absent). One writer owns each key, so updates are ordered.</summary>
    private sealed class KeyModel
    {
        public readonly HashSet<string?> Possible = [null];
    }

    public Orchestrator(Dictionary<string, string> a)
    {
        _provider = a["provider"];
        _duration = ParseDuration(a.GetValueOrDefault("duration", "10m"));
        _base = int.Parse(a.GetValueOrDefault("base-port", "20000"), CultureInfo.InvariantCulture);
        _out = Path.GetFullPath(a.GetValueOrDefault("out", Path.Combine(Path.GetTempPath(), "cloud-soak-" + _provider)));
        _leaseMs = int.Parse(a.GetValueOrDefault("lease-ms", "3000"), CultureInfo.InvariantCulture);
        _seed = int.Parse(a.GetValueOrDefault("seed", Environment.TickCount.ToString(CultureInfo.InvariantCulture)), CultureInfo.InvariantCulture);
        _rng = new Random(_seed);
        _prefix = "soak-" + DateTime.UtcNow.ToString("yyyyMMddHHmmss", CultureInfo.InvariantCulture) + "/";
        if (Directory.Exists(_out)) Directory.Delete(_out, recursive: true);
        Directory.CreateDirectory(_out);
        _log = new SoakLog(Path.Combine(_out, "soak.log"), _provider);
        for (int i = 0; i < _model.Length; i++) _model[i] = new KeyModel();
    }

    private static TimeSpan ParseDuration(string s) => s[^1] switch
    {
        'h' => TimeSpan.FromHours(double.Parse(s[..^1], CultureInfo.InvariantCulture)),
        'm' => TimeSpan.FromMinutes(double.Parse(s[..^1], CultureInfo.InvariantCulture)),
        's' => TimeSpan.FromSeconds(double.Parse(s[..^1], CultureInfo.InvariantCulture)),
        _ => TimeSpan.FromSeconds(double.Parse(s, CultureInfo.InvariantCulture)),
    };

    private void Log(string message) => _log.Write(message);

    private void Event(string kind, string detail)
    {
        lock (_events) _events[kind] = _events.GetValueOrDefault(kind) + 1;
        Log("EVENT " + kind + ": " + detail);
    }

    private void Violation(string message)
    {
        Interlocked.Increment(ref _violations);
        lock (_violationLog)
        {
            if (_violationLog.Count < 200) _violationLog.Add(message);
        }
        Log("VIOLATION " + message);
    }

    // ---- setup ---------------------------------------------------------------------------------------------------------

    private int EmulatorPort => _base;
    private int StoreProxyPort(int i) => _base + 1 + i;
    private int GcsUploadProxyPort => _base + 4;
    private int NodePort(int i) => _base + 10 + i;
    private int PeerProxyPort(int from, int to) => _base + 20 + from * Nodes + to;

    private async Task StartEmulatorAsync()
    {
        string dir = Path.Combine(_out, "emulator");
        Directory.CreateDirectory(dir);
        var psi = _provider switch
        {
            "s3" => new ProcessStartInfo("moto_server", ["-H", "127.0.0.1", "-p", EmulatorPort.ToString(CultureInfo.InvariantCulture)]),
            "azure" => new ProcessStartInfo("azurite-blob", ["--silent", "--skipApiVersionCheck", "--blobHost", "127.0.0.1", "--blobPort",
                EmulatorPort.ToString(CultureInfo.InvariantCulture), "--location", dir]),
            "gcs" => new ProcessStartInfo(Environment.GetEnvironmentVariable("FAKE_GCS_SERVER") ?? "fake-gcs-server",
                ["-scheme", "http", "-host", "127.0.0.1", "-port", EmulatorPort.ToString(CultureInfo.InvariantCulture), "-backend", "memory",
                 "-external-url", "http://127.0.0.1:" + GcsUploadProxyPort, "-public-host", "127.0.0.1:" + GcsUploadProxyPort, "-log-level", "warn"]),
            _ => throw new ArgumentException("unknown provider " + _provider),
        };
        psi.RedirectStandardOutput = true;
        psi.RedirectStandardError = true;
        _emulator = Process.Start(psi)!;
        FileStream emuLog = OpenOutput(Path.Combine(_out, "emulator.log"));
        var emuLock = new Lock();
        _ = OutputPump.CopyAsync(_emulator.StandardOutput.BaseStream, emuLog, emuLock, Log, "the emulator (stdout)");
        _ = OutputPump.CopyAsync(_emulator.StandardError.BaseStream, emuLog, emuLock, Log, "the emulator (stderr)");
        var sw = Stopwatch.StartNew();
        while (true)
        {
            try
            {
                await Stores.CreateBucketAsync(_provider, EmulatorPort);
                break;
            }
            catch (Exception) when (sw.Elapsed < TimeSpan.FromSeconds(60))
            {
                await Task.Delay(500);
            }
        }
        Log("emulator " + _provider + " up on " + EmulatorPort + " (pid " + _emulator.Id + ")");
    }

    private void StartProxies()
    {
        var emu = new IPEndPoint(IPAddress.Loopback, EmulatorPort);
        for (int i = 0; i < Nodes; i++) _storeProxies[i] = new ChaosProxy("store-" + _ids[i], emu, StoreProxyPort(i));
        if (_provider == "gcs") _gcsUploadProxy = new ChaosProxy("store-gcs-upload", emu, GcsUploadProxyPort);
        for (int i = 0; i < Nodes; i++)
        {
            for (int j = 0; j < Nodes; j++)
            {
                if (i != j) _peerProxies[i, j] = new ChaosProxy("peer-" + _ids[i] + "-" + _ids[j], new IPEndPoint(IPAddress.Loopback, NodePort(j)), PeerProxyPort(i, j));
            }
        }
        for (int i = 0; i < Nodes; i++) _clients[i] = new TcpClusterNetwork.Peer("127.0.0.1:" + NodePort(i), TimeSpan.FromSeconds(10));
    }

    private void PrepareNode(int i)
    {
        var peers = new List<string>();
        for (int j = 0; j < Nodes; j++)
        {
            if (j != i) peers.Add(_ids[j] + "=127.0.0.1:" + PeerProxyPort(i, j));
        }
        string self = Environment.ProcessPath!;
        string dll = typeof(Orchestrator).Assembly.Location;
        var args = new List<string>();
        if (!self.EndsWith("RocksDb.Managed.Cloud.Soak", StringComparison.Ordinal)) args.Add(dll); // running under "dotnet"
        args.AddRange(["node", "--id", _ids[i], "--members", string.Join(',', _ids), "--listen", NodePort(i).ToString(CultureInfo.InvariantCulture),
            "--peers", string.Join(',', peers), "--provider", _provider, "--store-port", StoreProxyPort(i).ToString(CultureInfo.InvariantCulture),
            "--dir", Path.Combine(_out, "nodes", _ids[i]), "--log", Path.Combine(_out, "node-" + _ids[i] + ".log"), "--prefix", _prefix, "--lease-ms", _leaseMs.ToString(CultureInfo.InvariantCulture)]);
        _nodes[i] = new NodeProc { Args = [.. args], OutPath = Path.Combine(_out, "node-" + _ids[i] + ".out") };
    }

    private void StartNode(int i)
    {
        NodeProc n = _nodes[i];
        if (n.Process is { HasExited: false }) return;
        if (n.Process is not null)
        {
            n.Process.WaitForExit();
            Task.WaitAll(n.Pumps); // the old process's last output is in the file
            n.Process.Dispose();
            n.Process = null;
        }
        n.Out ??= OpenOutput(n.OutPath);
        var psi = new ProcessStartInfo(Environment.ProcessPath!, n.Args) { RedirectStandardOutput = true, RedirectStandardError = true };
        // A hard heap limit makes a leak fail loudly in the node's log (and keeps three concurrent soaks inside the machine).
        psi.Environment["DOTNET_GCHeapHardLimit"] = "0x20000000"; // 512 MiB
        psi.Environment["DOTNET_GCConserveMemory"] = "5";
        Process p = Process.Start(psi)!;
        string tag = "node " + _ids[i];
        n.Pumps =
        [
            OutputPump.CopyAsync(p.StandardOutput.BaseStream, n.Out, n.OutLock, Log, tag + " (stdout)"),
            OutputPump.CopyAsync(p.StandardError.BaseStream, n.Out, n.OutLock, Log, tag + " (stderr)"),
        ];
        n.Process = p;
    }

    /// <summary>An append-only file written straight through (no user-space buffer), so a crash loses nothing.</summary>
    private static FileStream OpenOutput(string path) => new(path, FileMode.Append, FileAccess.Write, FileShare.ReadWrite, bufferSize: 0);

    private void KillNode(int i)
    {
        Process? p = _nodes[i].Process;
        if (p is null || p.HasExited) return;
        p.Kill(entireProcessTree: true); // SIGKILL
        p.WaitForExit(10_000);
    }

    private async Task StopNodeGracefullyAsync(int i)
    {
        Process? p = _nodes[i].Process;
        if (p is null || p.HasExited) return;
        using (Process kill = Process.Start("kill", ["-TERM", p.Id.ToString(CultureInfo.InvariantCulture)])!) await kill.WaitForExitAsync();
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        try
        {
            await p.WaitForExitAsync(cts.Token);
        }
        catch (OperationCanceledException)
        {
            Log("node " + _ids[i] + " did not stop within 30 s after SIGTERM: killing it");
            KillNode(i);
        }
    }

    private bool IsRunning(int i) => _nodes[i].Process is { HasExited: false };

    // ---- cluster status ------------------------------------------------------------------------------------------------

    private readonly record struct NodeStatus(CloudClusterRole Role, ulong Term, string Leader, string Error);

    private async Task<NodeStatus?> StatusAsync(int i)
    {
        if (!IsRunning(i)) return null;
        try
        {
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(3));
            byte[] r = await _clients[i].CallAsync(Msg.Status, [], cts.Token);
            var rd = new TcpClusterProtocol.Reader(r);
            var role = (CloudClusterRole)rd.U8();
            ulong term = rd.U64();
            string leader = rd.Str();
            rd.U64();
            rd.I64();
            return new NodeStatus(role, term, leader, rd.Str());
        }
        catch (Exception)
        {
            return null;
        }
    }

    private async Task<int> FindLeaderAsync()
    {
        int best = -1;
        ulong bestTerm = 0;
        for (int i = 0; i < Nodes; i++)
        {
            NodeStatus? s = await StatusAsync(i);
            if (s is { Role: CloudClusterRole.Leader } st && st.Term >= bestTerm)
            {
                best = i;
                bestTerm = st.Term;
            }
            if (s is { } any && any.Term > _maxTerm) _maxTerm = any.Term;
        }
        if (best >= 0 && _ids[best] != _lastLeader)
        {
            if (_lastLeader is not null) Interlocked.Increment(ref _leaderChanges);
            _lastLeader = _ids[best];
            Log("leader is " + _ids[best] + " (term " + bestTerm + ")");
        }
        return best;
    }

    // ---- workload ------------------------------------------------------------------------------------------------------

    private static string MakeValue(int key, int writer, long counter, Random rng)
    {
        int pad = rng.Next(20, 1500);
        var sb = new StringBuilder(pad + 40);
        sb.Append(key).Append('|').Append(writer).Append('|').Append(counter).Append('|');
        for (int i = 0; i < pad; i++) sb.Append((char)('a' + (key + i + (int)counter) % 26));
        string body = sb.ToString();
        return body + "|" + Fnv(body).ToString("x16", CultureInfo.InvariantCulture);
    }

    private static ulong Fnv(string s)
    {
        ulong h = 14695981039346656037;
        foreach (char c in s) h = (h ^ c) * 1099511628211;
        return h;
    }

    /// <summary>A value read from any replica must be one the workload wrote to that key: right format, checksum, key, and
    /// a counter the writer issued.</summary>
    private string? CheckWellFormed(int key, string value)
    {
        int last = value.LastIndexOf('|');
        if (last < 0) return "no checksum";
        string body = value[..last];
        if (Fnv(body).ToString("x16", CultureInfo.InvariantCulture) != value[(last + 1)..]) return "checksum mismatch";
        string[] parts = body.Split('|');
        if (parts.Length < 4 || parts[0] != key.ToString(CultureInfo.InvariantCulture)) return "value of another key (" + parts[0] + ")";
        int writer = int.Parse(parts[1], CultureInfo.InvariantCulture);
        long counter = long.Parse(parts[2], CultureInfo.InvariantCulture);
        if (writer != key % Writers || counter > Interlocked.Read(ref _issued[writer])) return "never written (counter " + counter + ")";
        return null;
    }

    private static byte[] KeyBytes(int key) => Encoding.UTF8.GetBytes("k" + key.ToString("D6", CultureInfo.InvariantCulture));

    private async Task WriterAsync(int w, CancellationToken ct)
    {
        var rng = new Random(_seed * 31 + w);
        int leader = -1;
        int batches = 0;
        while (!ct.IsCancellationRequested)
        {
            if (leader < 0 || !IsRunning(leader))
            {
                leader = await FindLeaderAsync();
                if (leader < 0)
                {
                    await Task.Delay(200, CancellationToken.None);
                    continue;
                }
            }
            int count = rng.Next(1, 17);
            var keys = new List<int>(count);
            var values = new List<string?>(count);
            var payload = new TcpClusterProtocol.Writer().I32(count);
            for (int i = 0; i < count; i++)
            {
                int key = rng.Next(KeysPerWriter) * Writers + w;
                if (keys.Contains(key)) key = (key + Writers) % (KeysPerWriter * Writers);
                if (keys.Contains(key)) { payload = null; break; }
                keys.Add(key);
                if (rng.Next(10) == 0)
                {
                    values.Add(null);
                    payload.U8(2).Bytes(KeyBytes(key));
                }
                else
                {
                    long counter = Interlocked.Increment(ref _issued[w]);
                    string v = MakeValue(key, w, counter, rng);
                    values.Add(v);
                    payload.U8(1).Bytes(KeyBytes(key)).Bytes(Encoding.UTF8.GetBytes(v));
                }
            }
            if (payload is null) continue;

            byte outcome;
            try
            {
                byte[] r = await _clients[leader].CallAsync(Msg.Write, payload.ToArray(), CancellationToken.None);
                outcome = r[0];
            }
            catch (Exception)
            {
                outcome = Msg.Uncertain; // the request may have been applied before the connection failed
                Interlocked.Increment(ref _transportErrors);
            }
            lock (_model)
            {
                for (int i = 0; i < keys.Count; i++)
                {
                    KeyModel m = _model[keys[i]];
                    if (outcome == Msg.Ok)
                    {
                        m.Possible.Clear();
                        m.Possible.Add(values[i]);
                    }
                    else if (outcome == Msg.Uncertain)
                    {
                        m.Possible.Add(values[i]);
                    }
                }
            }
            switch (outcome)
            {
                case Msg.Ok:
                    Interlocked.Increment(ref _ok);
                    long now = Environment.TickCount64;
                    long gap = now - Interlocked.Exchange(ref _lastOkTicks, now);
                    if (gap > Interlocked.Read(ref _maxGapMs) && !_finalPhase) Interlocked.Exchange(ref _maxGapMs, gap);
                    break;
                case Msg.Rejected:
                    Interlocked.Increment(ref _rejected);
                    leader = -1;
                    break;
                default:
                    Interlocked.Increment(ref _uncertain);
                    leader = -1;
                    await Task.Delay(50, CancellationToken.None);
                    break;
            }
            if (++batches % 25 == 0) await CheckOwnKeysAsync(w, rng);
            if (batches % 40 == 0) await CheckFollowerAsync(w, rng);
            await Task.Delay(rng.Next(0, 10), CancellationToken.None);
        }
    }

    /// <summary>Reads some of this writer's keys from the leader: each must hold a value it may hold (no lost acknowledged write).</summary>
    private async Task CheckOwnKeysAsync(int w, Random rng)
    {
        var keys = new int[32];
        for (int i = 0; i < keys.Length; i++) keys[i] = rng.Next(KeysPerWriter) * Writers + w;
        for (int attempt = 0; attempt < 6; attempt++)
        {
            int leader = await FindLeaderAsync();
            if (leader < 0)
            {
                await Task.Delay(500);
                continue;
            }
            (CloudClusterRole role, string?[] values)? read = await ReadAsync(leader, keys);
            if (read is null || read.Value.role != CloudClusterRole.Leader)
            {
                await Task.Delay(500);
                continue;
            }
            string? bad = null;
            lock (_model)
            {
                for (int i = 0; i < keys.Length && bad is null; i++)
                {
                    if (!_model[keys[i]].Possible.Contains(read.Value.values[i]))
                    {
                        bad = "key " + keys[i] + " on leader " + _ids[leader] + " = " + Describe(read.Value.values[i]) + ", expected one of " +
                              string.Join(" / ", _model[keys[i]].Possible.Select(Describe));
                    }
                }
            }
            Interlocked.Increment(ref _readChecks);
            if (bad is null) return;
            // A deposed leader that does not know it yet serves stale reads: look again before calling it a violation.
            Interlocked.Increment(ref _staleRetries);
            if (attempt == 5) Violation("lost or unexpected value: " + bad);
            await Task.Delay(1000);
        }
    }

    private async Task CheckFollowerAsync(int w, Random rng)
    {
        int node = rng.Next(Nodes);
        var keys = new int[32];
        for (int i = 0; i < keys.Length; i++) keys[i] = rng.Next(KeysPerWriter * Writers);
        (CloudClusterRole role, string?[] values)? read = await ReadAsync(node, keys);
        if (read is null) return;
        Interlocked.Increment(ref _followerChecks);
        for (int i = 0; i < keys.Length; i++)
        {
            if (read.Value.values[i] is { } v && CheckWellFormed(keys[i], v) is { } why)
            {
                Violation("garbage on " + _ids[node] + " (" + read.Value.role + ") key " + keys[i] + ": " + why);
            }
        }
    }

    private static string Describe(string? v) => v is null ? "<absent>" : v[..Math.Min(v.Length, 24)] + "...";

    private async Task<(CloudClusterRole role, string?[] values)?> ReadAsync(int node, int[] keys)
    {
        if (!IsRunning(node)) return null;
        var payload = new TcpClusterProtocol.Writer().I32(keys.Length);
        foreach (int k in keys) payload.Bytes(KeyBytes(k));
        try
        {
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            byte[] r = await _clients[node].CallAsync(Msg.Get, payload.ToArray(), cts.Token);
            var rd = new TcpClusterProtocol.Reader(r);
            var role = (CloudClusterRole)rd.U8();
            int n = rd.I32();
            var values = new string?[n];
            for (int i = 0; i < n; i++) values[i] = rd.U8() == 0 ? null : Encoding.UTF8.GetString(rd.Bytes());
            return (role, values);
        }
        catch (Exception)
        {
            return null;
        }
    }

    // ---- faults --------------------------------------------------------------------------------------------------------

    private void IsolateFromPeers(int i, bool blackhole)
    {
        for (int j = 0; j < Nodes; j++)
        {
            if (j == i) continue;
            foreach (ChaosProxy p in new[] { _peerProxies[i, j], _peerProxies[j, i] })
            {
                if (blackhole) p.Blackhole = true;
                else p.Refuse = true;
                p.ResetAll();
            }
        }
    }

    private IEnumerable<ChaosProxy> StoreProxies(int node)
    {
        if (node >= 0)
        {
            yield return _storeProxies[node];
            yield break;
        }
        foreach (ChaosProxy p in _storeProxies) yield return p;
        if (_gcsUploadProxy is not null) yield return _gcsUploadProxy;
    }

    private void ClearAllFaults()
    {
        foreach (ChaosProxy p in _storeProxies) p.Clear();
        _gcsUploadProxy?.Clear();
        foreach (ChaosProxy? p in _peerProxies) p?.Clear();
    }

    private async Task FaultLoopAsync(CancellationToken ct)
    {
        await Task.Delay(TimeSpan.FromSeconds(20), ct);
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await OneFaultAsync(ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                return;
            }
            catch (Exception e)
            {
                Log("fault step failed: " + e.Message);
            }
            ClearAllFaults();
            for (int i = 0; i < Nodes; i++) StartNode(i);
            await Task.Delay(TimeSpan.FromSeconds(_rng.Next(5, 25)), ct);
        }
    }

    private async Task OneFaultAsync(CancellationToken ct)
    {
        int leader = await FindLeaderAsync();
        int target = _rng.Next(Nodes);
        TimeSpan hold = TimeSpan.FromSeconds(_rng.Next(5, 30));
        int pick = _rng.Next(100);
        if (pick < 14)
        {
            int victim = leader >= 0 ? leader : target;
            Event("kill-leader", "SIGKILL " + _ids[victim] + ", restart in " + hold.TotalSeconds + " s");
            KillNode(victim);
            await Task.Delay(hold, ct);
        }
        else if (pick < 24)
        {
            int victim = leader >= 0 && target == leader ? (target + 1) % Nodes : target;
            Event("kill-follower", "SIGKILL " + _ids[victim] + ", restart in " + hold.TotalSeconds + " s");
            KillNode(victim);
            await Task.Delay(hold, ct);
        }
        else if (pick < 30)
        {
            Event("restart-graceful", "SIGTERM " + _ids[target]);
            await StopNodeGracefullyAsync(target);
            await Task.Delay(TimeSpan.FromSeconds(_rng.Next(1, 8)), ct);
        }
        else if (pick < 36)
        {
            if (leader >= 0)
            {
                Event("step-down", _ids[leader]);
                try
                {
                    await _clients[leader].CallAsync(Msg.StepDown, [], ct);
                }
                catch (Exception e)
                {
                    Log("step-down call failed: " + e.Message);
                }
            }
        }
        else if (pick < 48)
        {
            bool blackhole = _rng.Next(2) == 0;
            int victim = _rng.Next(3) == 0 ? target : leader >= 0 ? leader : target;
            Event("partition", (blackhole ? "blackhole " : "refuse ") + _ids[victim] + " from its peers for " + hold.TotalSeconds + " s" + (victim == leader ? " (leader)" : ""));
            IsolateFromPeers(victim, blackhole);
            await Task.Delay(hold, ct);
        }
        else if (pick < 58)
        {
            int node = _rng.Next(2) == 0 ? -1 : target;
            int latency = _rng.Next(50, 800);
            Event("store-latency", latency + " ms (+jitter) for " + (node < 0 ? "all nodes" : _ids[node]) + " for " + hold.TotalSeconds + " s");
            foreach (ChaosProxy p in StoreProxies(node))
            {
                p.LatencyMs = latency;
                p.JitterMs = latency / 2;
            }
            await Task.Delay(hold, ct);
        }
        else if (pick < 70)
        {
            int node = _rng.Next(2) == 0 ? -1 : target;
            double p1 = _rng.Next(2, 25) / 100.0;
            Event("store-resets", "reset " + (p1 * 100) + "% of chunks (both directions) for " + (node < 0 ? "all nodes" : _ids[node]) + " for " + hold.TotalSeconds + " s");
            foreach (ChaosProxy p in StoreProxies(node))
            {
                Volatile.Write(ref p.ResetUpProbability, p1);
                Volatile.Write(ref p.ResetDownProbability, p1);
            }
            await Task.Delay(hold, ct);
        }
        else if (pick < 78)
        {
            int node = _rng.Next(3) == 0 ? target : -1;
            TimeSpan outage = TimeSpan.FromSeconds(_rng.Next(3, 20));
            Event("store-outage", "blackhole the object store for " + (node < 0 ? "all nodes" : _ids[node]) + " for " + outage.TotalSeconds + " s");
            foreach (ChaosProxy p in StoreProxies(node))
            {
                p.Blackhole = true;
                p.ResetAll();
            }
            await Task.Delay(outage, ct);
        }
        else if (pick < 86)
        {
            int latency = _rng.Next(20, 400);
            Event("peer-latency", latency + " ms on every node-to-node link for " + hold.TotalSeconds + " s");
            foreach (ChaosProxy? p in _peerProxies)
            {
                if (p is null) continue;
                p.LatencyMs = latency;
                p.JitterMs = latency;
            }
            await Task.Delay(hold, ct);
        }
        else if (pick < 93)
        {
            int a = target, b = (target + 1 + _rng.Next(Nodes - 1)) % Nodes;
            Event("kill-majority", "SIGKILL " + _ids[a] + " and " + _ids[b] + " (no quorum), restart in " + hold.TotalSeconds + " s");
            KillNode(a);
            KillNode(b);
            await Task.Delay(hold, ct);
        }
        else
        {
            Event("kill-all", "SIGKILL every node, restart in " + Math.Min(10, hold.TotalSeconds) + " s");
            for (int i = 0; i < Nodes; i++) KillNode(i);
            await Task.Delay(TimeSpan.FromSeconds(Math.Min(10, hold.TotalSeconds)), ct);
        }
    }

    // ---- run -----------------------------------------------------------------------------------------------------------

    public async Task<int> RunAsync()
    {
        Log("soak " + _provider + " for " + _duration + ", seed " + _seed + ", prefix " + _prefix + ", lease " + _leaseMs + " ms, out " + _out);
        await StartEmulatorAsync();
        StartProxies();
        for (int i = 0; i < Nodes; i++)
        {
            PrepareNode(i);
            StartNode(i);
        }
        var sw = Stopwatch.StartNew();
        using var faultCts = new CancellationTokenSource();
        var writers = new Task[Writers];
        for (int w = 0; w < Writers; w++)
        {
            int ww = w;
            writers[w] = Task.Run(() => WriterAsync(ww, _stopWorkload.Token));
        }
        Task faults = Task.Run(() => FaultLoopAsync(faultCts.Token));
        long lastReport = 0;
        while (sw.Elapsed < _duration)
        {
            await Task.Delay(1000);
            if (_emulator!.HasExited)
            {
                Violation("the emulator process exited (code " + _emulator.ExitCode + ")");
                break;
            }
            if (sw.ElapsedMilliseconds - lastReport >= 60_000)
            {
                lastReport = sw.ElapsedMilliseconds;
                await ProgressAsync(sw.Elapsed);
            }
        }
        Log("duration reached: stopping faults");
        await faultCts.CancelAsync();
        try
        {
            await faults;
        }
        catch (OperationCanceledException)
        {
        }
        ClearAllFaults();
        for (int i = 0; i < Nodes; i++) StartNode(i);
        _finalPhase = true;
        await Task.Delay(TimeSpan.FromSeconds(15)); // writers continue on the healed cluster for a while
        await _stopWorkload.CancelAsync();
        await Task.WhenAll(writers);
        bool ok = await FinalVerificationAsync();
        await ProgressAsync(sw.Elapsed);
        WriteReport(sw.Elapsed, ok);
        for (int i = 0; i < Nodes; i++) KillNode(i);
        try
        {
            _emulator!.Kill(entireProcessTree: true);
        }
        catch (Exception)
        {
        }
        _log.Dispose();
        return ok && Interlocked.Read(ref _violations) == 0 ? 0 : 1;
    }

    private IEnumerable<ChaosProxy> AllProxies()
    {
        foreach (ChaosProxy p in _storeProxies) yield return p;
        if (_gcsUploadProxy is not null) yield return _gcsUploadProxy;
        foreach (ChaosProxy? p in _peerProxies)
        {
            if (p is not null) yield return p;
        }
    }

    private static long RssMiB(int pid)
    {
        try
        {
            foreach (string line in File.ReadLines("/proc/" + pid.ToString(CultureInfo.InvariantCulture) + "/status"))
            {
                if (line.StartsWith("VmRSS:", StringComparison.Ordinal))
                    return long.Parse(line.AsSpan(6).Trim().TrimEnd("kB").Trim(), CultureInfo.InvariantCulture) >> 10;
            }
        }
        catch (Exception)
        {
        }
        return -1;
    }

    private async Task ProgressAsync(TimeSpan elapsed)
    {
        var sb = new StringBuilder();
        for (int i = 0; i < Nodes; i++)
        {
            NodeStatus? s = await StatusAsync(i);
            sb.Append(_ids[i]).Append('=').Append(s is { } st ? st.Role + "/t" + st.Term : (IsRunning(i) ? "?" : "down"));
            if (IsRunning(i)) sb.Append('/').Append(RssMiB(_nodes[i].Process!.Id)).Append("MiB");
            sb.Append(' ');
        }
        using (Process self = Process.GetCurrentProcess())
        {
            sb.Append("| orchestrator ").Append(self.WorkingSet64 >> 20).Append("MiB heap ").Append(GC.GetTotalMemory(false) >> 20).Append("MiB committed ")
                .Append(GC.GetGCMemoryInfo().TotalCommittedBytes >> 20).Append("MiB threads ").Append(self.Threads.Count);
            // The GC sizes itself from the memory cgroup (shared by every process in it), not from the machine.
            GCMemoryInfo gc = GC.GetGCMemoryInfo();
            sb.Append(" gc-load ").Append(gc.MemoryLoadBytes >> 20).Append('/').Append(gc.TotalAvailableMemoryBytes >> 20)
                .Append("MiB (high ").Append(gc.HighMemoryLoadThresholdBytes >> 20).Append("MiB)");
        }
        long acceptErrors = 0;
        string? lastAcceptError = null;
        int open = 0;
        long overLimit = 0;
        foreach (ChaosProxy p in AllProxies())
        {
            open += p.ActiveConnections;
            overLimit += Interlocked.Read(ref p.RefusedOverLimit);
            acceptErrors += Interlocked.Read(ref p.AcceptErrors);
            lastAcceptError = p.LastAcceptError ?? lastAcceptError;
        }
        sb.Append(" proxy-connections ").Append(open);
        if (overLimit > 0) sb.Append(" proxy-refused-over-limit ").Append(overLimit);
        if (acceptErrors > 0) sb.Append(" proxy-accept-errors ").Append(acceptErrors).Append(" (").Append(lastAcceptError).Append(')');
        Log("PROGRESS " + elapsed.ToString(@"hh\:mm\:ss", CultureInfo.InvariantCulture) + " ok " + _ok + " uncertain " + _uncertain + " rejected " + _rejected +
            " transport-errors " + _transportErrors + " leader-checks " + _readChecks + " follower-checks " + _followerChecks + " stale-retries " + _staleRetries +
            " violations " + _violations + " leader-changes " + _leaderChanges + " max-term " + _maxTerm + " max-write-gap " + _maxGapMs + " ms | " + sb);
    }

    /// <summary>
    /// After the faults stop: every key on the leader holds a value it may hold, every follower converges to exactly the
    /// leader's contents, and after a graceful stop the cloud database (plus the last leader's WAL), migrated to a plain
    /// local database, holds the same.
    /// </summary>
    private async Task<bool> FinalVerificationAsync()
    {
        Log("final verification");
        int total = Writers * KeysPerWriter;
        var all = new int[total];
        for (int i = 0; i < total; i++) all[i] = i;
        string?[]? leaderView = null;
        int leader = -1;
        var sw = Stopwatch.StartNew();
        while (leaderView is null && sw.Elapsed < TimeSpan.FromMinutes(3))
        {
            leader = await FindLeaderAsync();
            if (leader >= 0) leaderView = await ReadAllAsync(leader, all, requireLeader: true);
            if (leaderView is null) await Task.Delay(1000);
        }
        if (leaderView is null)
        {
            Violation("no leader to verify against within 3 minutes after the faults stopped");
            return false;
        }
        int bad = 0;
        lock (_model)
        {
            for (int k = 0; k < total; k++)
            {
                if (!_model[k].Possible.Contains(leaderView[k]))
                {
                    if (bad++ < 20) Violation("final: key " + k + " = " + Describe(leaderView[k]) + ", expected one of " + string.Join(" / ", _model[k].Possible.Select(Describe)));
                }
            }
        }
        Log("final: leader " + _ids[leader] + " checked " + total + " keys, " + bad + " bad");
        for (int i = 0; i < Nodes; i++)
        {
            if (i == leader) continue;
            var conv = Stopwatch.StartNew();
            int diff = -1;
            while (conv.Elapsed < TimeSpan.FromMinutes(2))
            {
                string?[]? view = await ReadAllAsync(i, all, requireLeader: false);
                if (view is not null)
                {
                    diff = 0;
                    for (int k = 0; k < total; k++) diff += view[k] == leaderView[k] ? 0 : 1;
                    if (diff == 0) break;
                }
                await Task.Delay(1000);
            }
            if (diff != 0) Violation("final: follower " + _ids[i] + " did not converge (" + diff + " keys differ after 2 minutes)");
            else Log("final: follower " + _ids[i] + " converged in " + conv.Elapsed.TotalSeconds.ToString("F1", CultureInfo.InvariantCulture) + " s");
        }

        // Graceful stop, then migrate the cloud database to a plain local one in the last leader's directory (its WAL holds
        // what was not flushed) and compare.
        for (int i = 0; i < Nodes; i++) await StopNodeGracefullyAsync(i);
        string leaderDir = Path.Combine(_out, "nodes", _ids[leader]);
        try
        {
            await using IObjectStore direct = Stores.Create(_provider, EmulatorPort);
            var cloud = new CloudStorageOptions { Store = direct, Prefix = _prefix };
            CloudMigrationResult m = await CloudMigration.MigrateToLocalAsync(cloud, leaderDir, CancellationToken.None);
            Log("final: migrated the cloud database to " + leaderDir + ": " + m);
            await using RocksDatabase db = await RocksDatabase.OpenAsync(leaderDir, new DbOptions());
            int diff = 0;
            for (int k = 0; k < total; k++)
            {
                byte[]? v = db.Get(KeyBytes(k));
                string? s = v is null ? null : Encoding.UTF8.GetString(v);
                if (s != leaderView[k] && diff++ < 10) Violation("final: migrated local copy differs at key " + k);
            }
            Log("final: migrated local database checked, " + diff + " keys differ");
            bad += diff;
        }
        catch (Exception e)
        {
            Violation("final: migration to local failed: " + e);
            bad++;
        }
        return bad == 0;
    }

    private async Task<string?[]?> ReadAllAsync(int node, int[] keys, bool requireLeader)
    {
        var result = new string?[keys.Length];
        for (int off = 0; off < keys.Length; off += 250)
        {
            int[] chunk = keys[off..Math.Min(keys.Length, off + 250)];
            (CloudClusterRole role, string?[] values)? r = await ReadAsync(node, chunk);
            if (r is null || (requireLeader && r.Value.role != CloudClusterRole.Leader)) return null;
            r.Value.values.CopyTo(result, off);
        }
        return result;
    }

    private void WriteReport(TimeSpan elapsed, bool finalOk)
    {
        var events = new Dictionary<string, int>();
        lock (_events) foreach (KeyValuePair<string, int> kv in _events) events[kv.Key] = kv.Value;
        var report = new Dictionary<string, object?>
        {
            ["provider"] = _provider,
            ["seed"] = _seed,
            ["duration"] = elapsed.ToString(),
            ["writesAcknowledged"] = _ok,
            ["writesUncertain"] = _uncertain,
            ["writesRejected"] = _rejected,
            ["transportErrors"] = _transportErrors,
            ["leaderReadChecks"] = _readChecks,
            ["followerReadChecks"] = _followerChecks,
            ["staleReadRetries"] = _staleRetries,
            ["leaderChanges"] = _leaderChanges,
            ["maxTerm"] = _maxTerm,
            ["maxWriteGapMs"] = _maxGapMs,
            ["faults"] = events,
            ["violations"] = _violations,
            ["violationSamples"] = _violationLog,
            ["finalVerification"] = finalOk,
            ["passed"] = finalOk && _violations == 0,
        };
        File.WriteAllText(Path.Combine(_out, "report.json"), JsonSerializer.Serialize(report, new JsonSerializerOptions { WriteIndented = true }));
        Log("REPORT " + JsonSerializer.Serialize(report));
    }
}

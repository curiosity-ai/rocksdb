using System.Net;
using System.Runtime.InteropServices;
using RocksDb.Managed.Cloud.Cluster;
using RocksDb.Managed.Db;

namespace RocksDb.Managed.Cloud.Soak;

/// <summary>Application messages between the orchestrator and a node (types from 100 up on the node's cluster port).</summary>
internal static class Msg
{
    public const byte Status = 100, Write = 101, Get = 102, StepDown = 103;

    public const byte Ok = 0, Rejected = 1, Uncertain = 2;
}

/// <summary>One cluster member in its own process: <c>soak node ...</c>. Killed with SIGKILL by the orchestrator, or
/// stopped with SIGTERM (graceful: releases the lease).</summary>
internal static class NodeHost
{
    private static SoakLog? s_log;

    public static async Task<int> RunAsync(Dictionary<string, string> a)
    {
        string id = a["id"];
        using var log = new SoakLog(a["log"], consoleTag: null);
        s_log = log;
        string[] members = a["members"].Split(',');
        var peers = new Dictionary<string, string>();
        foreach (string p in a["peers"].Split(',', StringSplitOptions.RemoveEmptyEntries))
        {
            string[] kv = p.Split('=');
            peers[kv[0]] = kv[1];
        }
        IObjectStore store = Stores.Create(a["provider"], int.Parse(a["store-port"], System.Globalization.CultureInfo.InvariantCulture));
        var network = new TcpClusterNetwork(peers, TimeSpan.FromSeconds(3));
        CloudClusterNode? node = null;
        await using var server = new TcpClusterServer(new IPEndPoint(IPAddress.Loopback, int.Parse(a["listen"], System.Globalization.CultureInfo.InvariantCulture)),
            (type, payload, ct) => HandleAsync(node, type, payload, ct));
        var options = new CloudClusterOptions
        {
            NodeId = id,
            Members = members,
            LocalPath = a["dir"],
            Cloud = new CloudStorageOptions
            {
                Store = store,
                Prefix = a["prefix"],
                WriterId = id,
                // A bounded cache, so that evictions and remote (ranged) reads are part of the soak.
                LocalCacheCapacityBytes = 8L << 20,
                MaxManifestFileSize = 256 * 1024,
                FileDeletionDelay = TimeSpan.FromSeconds(60),
            },
            DbOptions = new DbOptions { CreateIfMissing = true, MaxBackgroundJobs = 2 },
            ColumnFamilies = [new ColumnFamilyDescriptor(ColumnFamilyDescriptor.DefaultColumnFamilyName,
                new ColumnFamilyOptions { WriteBufferSize = 256 * 1024, TargetFileSizeBase = 256 * 1024, MaxBytesForLevelBase = 1 << 20 })],
            LeaseDuration = TimeSpan.FromMilliseconds(int.Parse(a["lease-ms"], System.Globalization.CultureInfo.InvariantCulture)),
            CommitTimeout = TimeSpan.FromSeconds(5),
            CatchUpInterval = TimeSpan.FromMilliseconds(50),
            RefreshInterval = TimeSpan.FromMilliseconds(500),
        };
        node = await CloudClusterNode.StartAsync(options, network, CancellationToken.None);
        server.Attach(node);
        node.RoleChanged += static (n, role) => Log(n.NodeId, "role " + role + " term " + n.Term);
        Log(id, "started");

        var stopped = new TaskCompletionSource();
        using PosixSignalRegistration term = PosixSignalRegistration.Create(PosixSignal.SIGTERM, ctx =>
        {
            ctx.Cancel = true;
            stopped.TrySetResult();
        });
        using PosixSignalRegistration intr = PosixSignalRegistration.Create(PosixSignal.SIGINT, ctx =>
        {
            ctx.Cancel = true;
            stopped.TrySetResult();
        });
        await stopped.Task;
        Log(id, "stopping (graceful)");
        await node.DisposeAsync();
        network.Dispose();
        await store.DisposeAsync();
        Log(id, "stopped");
        return 0;
    }

    private static void Log(string id, string message) => s_log?.Write(id + " " + message);

    private static async ValueTask<byte[]> HandleAsync(CloudClusterNode? node, byte type, byte[] payload, CancellationToken ct)
    {
        if (node is null) throw new InvalidOperationException("starting");
        switch (type)
        {
            case Msg.Status:
            {
                WalPosition commit = node.CommitPosition;
                string err = node.LastError?.Message ?? "";
                if (err.Length > 300) err = err[..300];
                return new TcpClusterProtocol.Writer().U8((byte)node.Role).U64(node.Term).Str(node.LeaderId ?? "")
                    .U64(commit.LogNumber).I64(commit.Offset).Str(err).ToArray();
            }
            case Msg.Write:
            {
                WriteBatch batch = WriteBatch.Rent();
                try
                {
                    var rd = new TcpClusterProtocol.Reader(payload);
                    int n = rd.I32();
                    for (int i = 0; i < n; i++)
                    {
                        byte op = rd.U8();
                        ReadOnlySpan<byte> key = rd.Bytes();
                        if (op == 1) batch.Put(key, rd.Bytes());
                        else batch.Delete(key);
                    }
                    try
                    {
                        await node.WriteAsync(batch, ct);
                        return [Msg.Ok];
                    }
                    catch (NotLeaderException e)
                    {
                        return new TcpClusterProtocol.Writer().U8(e.WriteMayHaveBeenApplied ? Msg.Uncertain : Msg.Rejected).Str(e.Message).ToArray();
                    }
                    catch (Exception e)
                    {
                        return new TcpClusterProtocol.Writer().U8(Msg.Uncertain).Str(e.GetType().Name + ": " + e.Message).ToArray();
                    }
                }
                finally
                {
                    batch.Dispose();
                }
            }
            case Msg.Get:
            {
                RocksDatabase db = node.Database ?? throw new InvalidOperationException("no database open");
                var rd = new TcpClusterProtocol.Reader(payload);
                int n = rd.I32();
                var w = new TcpClusterProtocol.Writer().U8((byte)node.Role).I32(n);
                for (int i = 0; i < n; i++)
                {
                    byte[]? v = db.Get(rd.Bytes());
                    if (v is null) w.U8(0);
                    else w.U8(1).Bytes(v);
                }
                return w.ToArray();
            }
            case Msg.StepDown:
                await node.StepDownAsync(ct);
                return [Msg.Ok];
            default:
                throw new InvalidOperationException("unknown message " + type);
        }
    }
}

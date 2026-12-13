using System.Diagnostics;
using RocksDb.Managed.Cloud.Cluster;

namespace RocksDb.Managed.Cloud.Tests;

/// <summary>
/// The cloud cluster layer: election, WAL shipping with majority acknowledgements, follower reads, failover without
/// losing acknowledged writes, planned hand-over and partitions. In-process nodes over <see cref="InMemoryClusterNetwork"/>
/// and an <see cref="InMemoryObjectStore"/> (the S3 variant runs the failover scenario on the emulator).
/// </summary>
[TestClass]
public sealed class ClusterTests
{
    private sealed class Cluster : IAsyncDisposable
    {
        public readonly InMemoryClusterNetwork Network = new();
        public readonly IObjectStore Store;
        public readonly string Prefix;
        public readonly TempDir Dir = new("cluster");
        public readonly string[] Members;
        public readonly Dictionary<string, CloudClusterNode> Nodes = new();
        public readonly TimeSpan Lease;
        /// <summary>Per-node store (e.g. a wrapper that holds requests); null: <see cref="Store"/> for every node.</summary>
        public Func<string, IObjectStore>? StoreFor;

        public Cluster(IObjectStore store, int size, TimeSpan lease)
        {
            Store = store;
            Prefix = T.UniquePrefix("cluster");
            Lease = lease;
            Members = new string[size];
            for (int i = 0; i < size; i++) Members[i] = "n" + i;
        }

        public CloudClusterOptions Options(string id) => new()
        {
            NodeId = id,
            Members = Members,
            LocalPath = Dir.Sub(id),
            Cloud = new CloudStorageOptions { Store = StoreFor?.Invoke(id) ?? Store, Prefix = Prefix },
            LeaseDuration = Lease,
            CatchUpInterval = TimeSpan.FromMilliseconds(10),
            RefreshInterval = TimeSpan.FromMilliseconds(200),
            CommitTimeout = TimeSpan.FromSeconds(5),
            FileDeletionDelay = TimeSpan.FromSeconds(30),
        };

        public async Task<CloudClusterNode> StartAsync(string id)
        {
            CloudClusterNode node = await CloudClusterNode.StartAsync(Options(id), Network.For(id), CancellationToken.None);
            Network.Register(node);
            Nodes[id] = node;
            return node;
        }

        public async Task StartAllAsync()
        {
            foreach (string m in Members) await StartAsync(m);
        }

        public async Task<CloudClusterNode> WaitForLeaderAsync(string? not = null, TimeSpan? timeout = null)
        {
            var sw = Stopwatch.StartNew();
            TimeSpan limit = timeout ?? TimeSpan.FromSeconds(30);
            while (sw.Elapsed < limit)
            {
                CloudClusterNode? leader = null;
                int leaders = 0;
                foreach (CloudClusterNode n in Nodes.Values)
                {
                    if (n.IsLeader && n.NodeId != not)
                    {
                        leaders++;
                        leader = n;
                    }
                }
                Assert.IsTrue(leaders <= 1 || not is not null, "two leaders at once");
                if (leader is not null) return leader;
                await Task.Delay(20);
            }
            var why = new System.Text.StringBuilder();
            foreach (CloudClusterNode n in Nodes.Values) why.Append('\n').Append(n.NodeId).Append(' ').Append(n.Role).Append(" term ").Append(n.Term).Append(": ").Append(n.LastError);
            Assert.Fail("no leader elected within " + limit + why);
            return null!;
        }

        public async Task CrashAsync(string id)
        {
            Network.Unregister(id);
            await Nodes[id].CrashAsync();
            Nodes.Remove(id);
        }

        public async ValueTask DisposeAsync()
        {
            foreach (CloudClusterNode n in Nodes.Values)
            {
                try
                {
                    await n.DisposeAsync();
                }
                catch (Exception)
                {
                }
            }
            Dir.Dispose();
        }
    }

    private static async Task PutRangeAsync(CloudClusterNode leader, int from, int count, int round = 0)
    {
        for (int i = from; i < from + count; i++) await leader.PutAsync(T.K(i), T.V(i, round), CancellationToken.None);
    }

    /// <summary>Waits until <paramref name="node"/>'s database shows the whole range (followers lag a little).</summary>
    private static async Task EventuallyHasRangeAsync(CloudClusterNode node, int from, int count, int round = 0)
    {
        var sw = Stopwatch.StartNew();
        while (true)
        {
            RocksDatabase? db = node.Database;
            bool all = db is not null;
            if (all)
            {
                try
                {
                    for (int i = from; i < from + count && all; i++)
                    {
                        byte[]? v = db!.Get(T.K(i));
                        all = v is not null && v.AsSpan().SequenceEqual(T.V(i, round));
                    }
                }
                catch (ObjectDisposedException)
                {
                    all = false; // replaced during a role change
                }
                catch (RocksDbException)
                {
                    all = false;
                }
            }
            if (all) return;
            if (sw.Elapsed > TimeSpan.FromSeconds(20))
            {
                int present = 0;
                try
                {
                    for (int i = from; i < from + count; i++) present += node.Database?.Get(T.K(i)) is null ? 0 : 1;
                }
                catch (Exception)
                {
                }
                Assert.Fail(node.NodeId + " does not show keys " + from + ".." + (from + count - 1) + " (has " + present + "; role " + node.Role +
                    ", db " + (node.Database is null ? "none" : "open") + ", last error " + node.LastError + ")\n" + node.DebugState());
            }
            await Task.Delay(20);
        }
    }

    [TestMethod]
    public async Task ElectsOneLeaderAndFollowersServeReads()
    {
        await using var c = new Cluster(new InMemoryObjectStore(), 3, TimeSpan.FromMilliseconds(800));
        await c.StartAllAsync();
        CloudClusterNode leader = await c.WaitForLeaderAsync();
        await PutRangeAsync(leader, 0, 200);
        Assert.IsTrue(leader.CommitPosition > WalPosition.Zero);
        foreach (CloudClusterNode n in c.Nodes.Values)
        {
            if (n != leader)
            {
                Assert.AreEqual(CloudClusterRole.Follower, n.Role);
                await Assert.ThrowsExactlyAsync<NotLeaderException>(async () => await n.PutAsync(T.K(1), T.V(1), CancellationToken.None));
                await EventuallyHasRangeAsync(n, 0, 200); // from the shipped WAL, nothing flushed yet
            }
        }
        await leader.Database!.FlushAsync();
        await PutRangeAsync(leader, 200, 50);
        foreach (CloudClusterNode n in c.Nodes.Values) await EventuallyHasRangeAsync(n, 0, 250);
    }

    [TestMethod]
    public async Task FailoverKeepsEveryAcknowledgedWrite()
    {
        await using var c = new Cluster(new InMemoryObjectStore(), 3, TimeSpan.FromMilliseconds(800));
        await c.StartAllAsync();
        CloudClusterNode first = await c.WaitForLeaderAsync();
        await PutRangeAsync(first, 0, 100);
        await first.Database!.FlushAsync();
        await PutRangeAsync(first, 100, 300); // acknowledged by a majority, only in WALs
        string crashed = first.NodeId;
        await c.CrashAsync(crashed);

        CloudClusterNode second = await c.WaitForLeaderAsync();
        Assert.AreNotEqual(crashed, second.NodeId);
        Assert.IsTrue(second.Term > first.Term || second.Term >= 2);
        await EventuallyHasRangeAsync(second, 0, 400);
        await PutRangeAsync(second, 1000, 50);

        // The crashed node comes back as a follower and catches up.
        CloudClusterNode back = await c.StartAsync(crashed);
        await EventuallyHasRangeAsync(back, 0, 400);
        await EventuallyHasRangeAsync(back, 1000, 50);
        Assert.AreEqual(CloudClusterRole.Follower, back.Role);
    }

    [TestMethod]
    public async Task ANodeWhoseWriterOpenOutlastsItsLeaseDoesNotFenceTheNextLeader()
    {
        // n0's object store link stalls while n0, having won an election and taken the lease, opens the database as its
        // writer (nothing renews the lease meanwhile). Another node takes the lease over and leads. When n0's open
        // resumes, it must not commit an epoch over the new leader's: that would fence the new leader off, and whatever
        // the new leader flushed after n0's reads (with its WAL deleted) would be lost.
        var shared = new InMemoryObjectStore();
        var n0Store = new HeldStore(shared);
        await using var c = new Cluster(shared, 3, TimeSpan.FromMilliseconds(800)) { StoreFor = id => id == "n0" ? n0Store : shared };
        CloudClusterNode? n0 = null;
        var held = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        n0Store.BeforeGet = key =>
        {
            // The writer open's first read; a follower's refresh reads it too, but only as a follower.
            if (!key.EndsWith(CloudFileNames.CloudManifestName, StringComparison.Ordinal) || n0?.Role != CloudClusterRole.Candidate || release.Task.IsCompleted)
            {
                return Task.CompletedTask;
            }
            held.TrySetResult();
            return release.Task;
        };
        await c.StartAllAsync();
        n0 = c.Nodes["n0"];
        int n0LeaderTransitions = 0;
        n0.RoleChanged += (_, role) =>
        {
            if (role == CloudClusterRole.Leader && held.Task.IsCompleted) Interlocked.Increment(ref n0LeaderTransitions);
        };
        CloudClusterNode leader = await c.WaitForLeaderAsync();
        await PutRangeAsync(leader, 0, 100);

        // Crash leaders until n0 wins an election (and stalls in its open).
        for (int round = 0; !held.Task.IsCompleted; round++)
        {
            Assert.IsTrue(round < 20, "n0 never won an election");
            if (leader.NodeId == "n0")
            {
                await c.CrashAsync("n0");
                n0 = await c.StartAsync("n0");
                n0.RoleChanged += (_, role) =>
                {
                    if (role == CloudClusterRole.Leader && held.Task.IsCompleted) Interlocked.Increment(ref n0LeaderTransitions);
                };
            }
            else
            {
                string crashed = leader.NodeId;
                await c.CrashAsync(crashed);
                await Task.WhenAny(held.Task, WaitForOtherLeaderAsync(c, crashed));
                await c.StartAsync(crashed);
            }
            if (!held.Task.IsCompleted) leader = await c.WaitForLeaderAsync();
        }

        // n0 is stalled with the lease; the lease runs out and another node leads, writes and flushes.
        CloudClusterNode next = await c.WaitForLeaderAsync(not: "n0", timeout: TimeSpan.FromSeconds(30));
        await PutRangeAsync(next, 1000, 100);
        await next.Database!.FlushAsync();
        await PutRangeAsync(next, 2000, 100);

        release.TrySetResult();
        await Task.Delay(c.Lease * 3); // n0's open finishes (and fails) meanwhile
        Assert.AreEqual(0, Volatile.Read(ref n0LeaderTransitions), "n0 became the leader after its lease had been taken over");
        CloudClusterNode now = await c.WaitForLeaderAsync();
        Assert.AreEqual(next.NodeId, now.NodeId, "the leader that took over was deposed");
        await PutRangeAsync(now, 3000, 50);
        await EventuallyHasRangeAsync(now, 0, 100);
        await EventuallyHasRangeAsync(now, 1000, 100);
        await EventuallyHasRangeAsync(now, 2000, 100);
        await EventuallyHasRangeAsync(now, 3000, 50);
        await EventuallyHasRangeAsync(c.Nodes["n0"], 1000, 100);
    }

    private static async Task WaitForOtherLeaderAsync(Cluster c, string not)
    {
        var sw = Stopwatch.StartNew();
        while (sw.Elapsed < TimeSpan.FromSeconds(30))
        {
            foreach (CloudClusterNode n in c.Nodes.Values)
            {
                if (n.IsLeader && n.NodeId != not) return;
            }
            await Task.Delay(20);
        }
    }

    [TestMethod]
    public async Task PlannedStepDownHandsOverQuickly()
    {
        await using var c = new Cluster(new InMemoryObjectStore(), 3, TimeSpan.FromSeconds(5));
        await c.StartAllAsync();
        CloudClusterNode first = await c.WaitForLeaderAsync(timeout: TimeSpan.FromSeconds(30));
        await PutRangeAsync(first, 0, 100);
        var sw = Stopwatch.StartNew();
        await first.StepDownAsync(CancellationToken.None);
        CloudClusterNode second = await c.WaitForLeaderAsync(timeout: TimeSpan.FromSeconds(30));
        // A released lease is free at once: well under the 7.5 s an expired one takes.
        Assert.IsTrue(sw.Elapsed < TimeSpan.FromSeconds(5), "hand-over took " + sw.Elapsed);
        await EventuallyHasRangeAsync(second, 0, 100);
        await PutRangeAsync(second, 100, 10);
        await EventuallyHasRangeAsync(first, 0, 110);
    }

    [TestMethod]
    public async Task AnIsolatedLeaderStepsDownAndTheMajorityContinues()
    {
        await using var c = new Cluster(new InMemoryObjectStore(), 3, TimeSpan.FromMilliseconds(800));
        await c.StartAllAsync();
        CloudClusterNode first = await c.WaitForLeaderAsync();
        await PutRangeAsync(first, 0, 50);
        c.Network.Isolate(first.NodeId);
        // Writes on the cut-off leader cannot reach a majority.
        Exception e = await Assert.ThrowsAsync<Exception>(async () =>
        {
            for (int i = 0; i < 1000; i++) await first.PutAsync(T.K(5000 + i), T.V(i), CancellationToken.None);
        });
        Assert.IsTrue(e is NotLeaderException || e is RocksDbException { Code: StatusCode.TimedOut }, e.ToString());
        CloudClusterNode second = await c.WaitForLeaderAsync(not: first.NodeId);
        await EventuallyHasRangeAsync(second, 0, 50);
        await PutRangeAsync(second, 100, 20);
        c.Network.Heal(first.NodeId);
        await EventuallyHasRangeAsync(first, 100, 20);
        Assert.AreEqual(CloudClusterRole.Follower, first.Role);
    }

    [TestMethod]
    public async Task SingleNodeClusterWorks()
    {
        await using var c = new Cluster(new InMemoryObjectStore(), 1, TimeSpan.FromMilliseconds(500));
        await c.StartAllAsync();
        CloudClusterNode leader = await c.WaitForLeaderAsync();
        await PutRangeAsync(leader, 0, 20);
        await EventuallyHasRangeAsync(leader, 0, 20);
    }

    [TestMethod]
    public async Task FailoverOnTheS3Emulator()
    {
        IObjectStore? store = EmulatorStores.S3();
        if (store is null) Assert.Inconclusive("S3 emulator not configured");
        await using var c = new Cluster(store!, 3, TimeSpan.FromSeconds(1));
        await c.StartAllAsync();
        CloudClusterNode first = await c.WaitForLeaderAsync();
        await PutRangeAsync(first, 0, 100);
        await first.Database!.FlushAsync();
        await PutRangeAsync(first, 100, 100);
        await c.CrashAsync(first.NodeId);
        CloudClusterNode second = await c.WaitForLeaderAsync();
        await EventuallyHasRangeAsync(second, 0, 200);
        foreach (CloudClusterNode n in c.Nodes.Values) await EventuallyHasRangeAsync(n, 0, 200);
        await CloudMigration.DestroyAsync(new CloudStorageOptions { Store = store!, Prefix = c.Prefix }, CancellationToken.None);
    }

    [TestMethod]
    public async Task ReplicatesAndFailsOverOverTcp()
    {
        var store = new InMemoryObjectStore();
        using var dir = new TempDir("tcp");
        string[] ids = ["t0", "t1", "t2"];
        var servers = new Dictionary<string, TcpClusterServer>();
        foreach (string id in ids) servers[id] = new TcpClusterServer(new System.Net.IPEndPoint(System.Net.IPAddress.Loopback, 0), null);
        var nodes = new Dictionary<string, CloudClusterNode>();
        var networks = new List<TcpClusterNetwork>();
        try
        {
            foreach (string id in ids)
            {
                var peers = new Dictionary<string, string>();
                foreach (string other in ids)
                {
                    if (other != id) peers[other] = "127.0.0.1:" + servers[other].EndPoint.Port;
                }
                var network = new TcpClusterNetwork(peers, TimeSpan.FromSeconds(2));
                networks.Add(network);
                CloudClusterNode node = await CloudClusterNode.StartAsync(new CloudClusterOptions
                {
                    NodeId = id,
                    Members = ids,
                    LocalPath = dir.Sub(id),
                    Cloud = new CloudStorageOptions { Store = store, Prefix = "tcp/" },
                    LeaseDuration = TimeSpan.FromMilliseconds(800),
                    CatchUpInterval = TimeSpan.FromMilliseconds(10),
                    RefreshInterval = TimeSpan.FromMilliseconds(200),
                }, network, CancellationToken.None);
                servers[id].Attach(node);
                nodes[id] = node;
            }
            CloudClusterNode leader = await WaitForAsync(nodes.Values);
            await PutRangeAsync(leader, 0, 100);
            foreach (CloudClusterNode n in nodes.Values) await EventuallyHasRangeAsync(n, 0, 100);

            // Crash the leader and close its port: the others elect a new leader over TCP and keep every write.
            string old = leader.NodeId;
            await leader.CrashAsync();
            await servers[old].DisposeAsync();
            servers.Remove(old);
            nodes.Remove(old);
            CloudClusterNode next = await WaitForAsync(nodes.Values);
            await EventuallyHasRangeAsync(next, 0, 100);
            await PutRangeAsync(next, 100, 20);
            foreach (CloudClusterNode n in nodes.Values) await EventuallyHasRangeAsync(n, 0, 120);
        }
        finally
        {
            foreach (CloudClusterNode n in nodes.Values) await n.DisposeAsync();
            foreach (TcpClusterServer s in servers.Values) await s.DisposeAsync();
            foreach (TcpClusterNetwork n in networks) n.Dispose();
        }

        static async Task<CloudClusterNode> WaitForAsync(IEnumerable<CloudClusterNode> candidates)
        {
            var sw = Stopwatch.StartNew();
            while (sw.Elapsed < TimeSpan.FromSeconds(30))
            {
                foreach (CloudClusterNode n in candidates)
                {
                    if (n.IsLeader) return n;
                }
                await Task.Delay(20);
            }
            Assert.Fail("no leader over TCP");
            return null!;
        }
    }
}

namespace RocksDb.Managed.Cloud.Cluster;

/// <summary>A position in the WAL stream: WAL file number, then byte offset in it.</summary>
public readonly record struct WalPosition(ulong LogNumber, long Offset) : IComparable<WalPosition>
{
    /// <summary>Before every WAL.</summary>
    public static WalPosition Zero => default;

    /// <inheritdoc/>
    public int CompareTo(WalPosition other) =>
        LogNumber != other.LogNumber ? LogNumber.CompareTo(other.LogNumber) : Offset.CompareTo(other.Offset);

    /// <summary>Ordering.</summary>
    public static bool operator <(WalPosition a, WalPosition b) => a.CompareTo(b) < 0;
    /// <summary>Ordering.</summary>
    public static bool operator >(WalPosition a, WalPosition b) => a.CompareTo(b) > 0;
    /// <summary>Ordering.</summary>
    public static bool operator <=(WalPosition a, WalPosition b) => a.CompareTo(b) <= 0;
    /// <summary>Ordering.</summary>
    public static bool operator >=(WalPosition a, WalPosition b) => a.CompareTo(b) >= 0;

    /// <inheritdoc/>
    public override string ToString() => LogNumber + ":" + Offset;
}

/// <summary>A WAL file and its size.</summary>
public readonly record struct WalFileState(ulong LogNumber, long Size);

/// <summary>What a node currently is.</summary>
public enum CloudClusterRole
{
    /// <summary>Not started, or stopped.</summary>
    Stopped,
    /// <summary>A read replica: follows the leader through the object store and the shipped WAL.</summary>
    Follower,
    /// <summary>Taking over: collecting the newest WAL from a majority, acquiring the lease, opening the database.</summary>
    Candidate,
    /// <summary>The single writer.</summary>
    Leader,
}

/// <summary>How many nodes must hold a write's WAL record before the leader acknowledges the write.</summary>
public enum WriteAcknowledgement
{
    /// <summary>
    /// A majority of the members (the leader included). A write acknowledged this way survives the loss of any minority,
    /// including the leader's disk. The default.
    /// </summary>
    Majority,
    /// <summary>
    /// The leader alone (followers still receive the WAL asynchronously). Lower latency; writes acknowledged in the last
    /// moments before the leader's machine is lost can be lost on failover.
    /// </summary>
    Leader,
}

/// <summary>Thrown by write operations on a node that is not the leader (or stopped being the leader).</summary>
public sealed class NotLeaderException : InvalidOperationException
{
    /// <summary>Creates the exception for a write that was refused before it was applied.</summary>
    public NotLeaderException(string message, string? leaderHint) : this(message, leaderHint, writeMayHaveBeenApplied: false)
    {
    }

    /// <summary>Creates the exception.</summary>
    public NotLeaderException(string message, string? leaderHint, bool writeMayHaveBeenApplied) : base(message)
    {
        LeaderHint = leaderHint;
        WriteMayHaveBeenApplied = writeMayHaveBeenApplied;
    }

    /// <summary>The node believed to be the leader, if known.</summary>
    public string? LeaderHint { get; }

    /// <summary>
    /// False: the write was refused before it was applied (retry it on the leader). True: the node lost leadership while
    /// the write waited for its acknowledgements; it is in this node's WAL and may or may not survive (an indeterminate
    /// outcome, like a timeout).
    /// </summary>
    public bool WriteMayHaveBeenApplied { get; }
}

// ---- protocol -------------------------------------------------------------------------------------------------------

/// <summary>Leader -> follower: WAL bytes of <paramref name="LogNumber"/> at <paramref name="Offset"/> (possibly empty: moves
/// the follower to a new WAL, or probes its position).</summary>
/// <param name="Term">The leader's term.</param>
/// <param name="LeaderId">The leader's node id.</param>
/// <param name="LogNumber">WAL file number.</param>
/// <param name="Offset">Offset of <paramref name="Data"/> in the file.</param>
/// <param name="Data">The bytes (valid only during the call; receivers copy them).</param>
/// <param name="OldestLiveLog">The oldest WAL the leader still has: older ones were flushed and can be deleted.</param>
public readonly record struct AppendWalRequest(ulong Term, string LeaderId, ulong LogNumber, long Offset, ReadOnlyMemory<byte> Data, ulong OldestLiveLog);

/// <summary>Follower -> leader.</summary>
/// <param name="Accepted">False when the follower knows a newer term (the leader must step down) or there is a gap.</param>
/// <param name="Term">The follower's promised term.</param>
/// <param name="Size">The follower's size of the requested WAL file after the call (the leader resumes from there).</param>
public readonly record struct AppendWalResponse(bool Accepted, ulong Term, long Size);

/// <summary>Candidate -> node: promise to refuse WAL from leaders older than <paramref name="Term"/>, and report your WAL.</summary>
public readonly record struct PrepareRequest(ulong Term, string CandidateId);

/// <summary>Node -> candidate.</summary>
/// <param name="Promised">True when the node promised (it had not promised a newer term).</param>
/// <param name="Term">The node's promised term after the call.</param>
/// <param name="WalTerm">Term of the leader whose WAL the node holds.</param>
/// <param name="Files">The node's WAL files.</param>
public readonly record struct PrepareResponse(bool Promised, ulong Term, ulong WalTerm, WalFileState[] Files);

/// <summary>Candidate -> node: read WAL bytes (to catch up before taking over).</summary>
public readonly record struct ReadWalRequest(ulong LogNumber, long Offset, int MaxBytes);

/// <summary>Node -> candidate: the bytes (empty at the end of the file or when the file is gone).</summary>
public readonly record struct ReadWalResponse(byte[] Data);

/// <summary>Client side of the node-to-node protocol (implemented by a transport).</summary>
public interface IClusterPeerClient
{
    /// <summary>Ships WAL bytes to a follower.</summary>
    ValueTask<AppendWalResponse> AppendWalAsync(AppendWalRequest request, CancellationToken cancellationToken);

    /// <summary>Asks a node for its promise and WAL state.</summary>
    ValueTask<PrepareResponse> PrepareAsync(PrepareRequest request, CancellationToken cancellationToken);

    /// <summary>Reads WAL bytes from a node.</summary>
    ValueTask<ReadWalResponse> ReadWalAsync(ReadWalRequest request, CancellationToken cancellationToken);
}

/// <summary>
/// Connects nodes to each other. The cluster layer is transport-agnostic: implement this over gRPC, HTTP or anything
/// else, routing calls to the target node's <see cref="CloudClusterNode"/> handlers (<see cref="CloudClusterNode.HandleAppendWalAsync"/>,
/// <see cref="CloudClusterNode.HandlePrepareAsync"/>, <see cref="CloudClusterNode.HandleReadWalAsync"/>).
/// <see cref="InMemoryClusterNetwork"/> does it in process.
/// </summary>
public interface IClusterNetwork
{
    /// <summary>A client for <paramref name="nodeId"/>; calls fail with an exception when the node is unreachable.</summary>
    IClusterPeerClient GetClient(string nodeId);
}

using System.Runtime.InteropServices;

namespace RocksDb.Managed.Replication.Tests;

/// <summary>
/// A write batch larger than a WAL chunk (or a payload larger than a message) needs a buffer of its own size for as
/// long as it is being sent or received, and not one moment longer: a stream used to keep the largest batch it ever
/// carried for its whole life, and the receiving and uploading sides handed theirs to <see cref="RocksArrayPool{T}"/>,
/// which keeps arrays of up to 1 GB until memory pressure trims it. Measured downstream (Stage pushing golang/go in
/// 64 MB batches): 2 x 134 MB idle on a primary with two replicas.
/// </summary>
[TestClass]
public sealed class LargeBatchBufferTests
{
    private const int ChunkBytes = 64 * 1024;

    [TestMethod]
    public async Task ATailDropsTheBufferOfABatchLargerThanAChunk_AtItsNextRead()
    {
        using var dir = new TempDir("large-batch");
        await using RocksDatabase db = await RocksDatabase.OpenAsync(dir.Sub("db"), DbOpts(null));

        var large = new byte[4 << 20];
        new Random(7).NextBytes(large);
        db.Put(U("large"), large);
        db.Put(U("small-1"), U("x"));

        using WalTailer tailer = new ReplicationSource(db).TailWal(1, ChunkBytes);

        Assert.IsTrue(tailer.TryReadChunk(out WalChunk first));
        Assert.AreEqual(1, first.BatchCount, "the large batch is a chunk on its own");
        Assert.IsTrue(first.Buffer.Length >= large.Length, "it needs a buffer of its size while it is sent");
        byte[] largeBuffer = first.Buffer;

        Assert.IsTrue(tailer.TryReadChunk(out WalChunk second));
        Assert.AreNotSame(largeBuffer, second.Buffer, "the next read no longer holds the large buffer");
        Assert.IsTrue(second.Buffer.Length <= ChunkBytes, second.Buffer.Length + " B kept for a chunk of at most " + ChunkBytes);

        // Not handed to the pool either: the pool would hand it back here (one array per size per thread).
        byte[] rented = RocksArrayPool<byte>.Shared.Rent(largeBuffer.Length);
        Assert.AreNotSame(largeBuffer, rented);
        RocksArrayPool<byte>.Shared.Return(rented);

        // Chunks that fit keep reusing one pooled buffer.
        db.Put(U("small-2"), U("y"));
        Assert.IsTrue(tailer.TryReadChunk(out WalChunk third));
        Assert.AreSame(second.Buffer, third.Buffer);
    }

    [TestMethod]
    public void AReassembledPayload_IsNotKeptByThePoolOnceReleased()
    {
        const int Total = 3 << 20;
        using var buffer = new FragmentBuffer();
        buffer.Begin(Total);

        var piece = new byte[Total / 3];
        for (int offset = 0; offset < Total; offset += piece.Length) Assert.IsTrue(buffer.TryAppend(offset, piece));
        Assert.IsTrue(buffer.IsComplete);
        Assert.IsTrue(MemoryMarshal.TryGetArray(buffer.Memory, out ArraySegment<byte> held));

        buffer.Release();

        byte[] rented = RocksArrayPool<byte>.Shared.Rent(Total);
        Assert.AreNotSame(held.Array, rented, "the payload's buffer went back to the pool");
        RocksArrayPool<byte>.Shared.Return(rented);
    }
}

using System.Diagnostics;
using System.Globalization;
using System.Text.Json;

namespace RocksDb.Managed.Cloud.Cluster;

/// <summary>The content of the lease object.</summary>
/// <param name="Term">Leadership term: increases by one with every new leader.</param>
/// <param name="Holder">The leader's node id.</param>
/// <param name="Renewals">Renewal counter (each renewal rewrites the object, which changes its version).</param>
public readonly record struct LeaseRecord(ulong Term, string Holder, ulong Renewals)
{
    internal byte[] Encode()
    {
        using var ms = new MemoryStream();
        using (var w = new Utf8JsonWriter(ms))
        {
            w.WriteStartObject();
            w.WriteNumber("term", Term);
            w.WriteString("holder", Holder);
            w.WriteNumber("renewals", Renewals);
            w.WriteString("written", DateTimeOffset.UtcNow.ToString("O", CultureInfo.InvariantCulture));
            w.WriteEndObject();
        }
        return ms.ToArray();
    }

    internal static LeaseRecord Decode(byte[] data)
    {
        try
        {
            using JsonDocument doc = JsonDocument.Parse(data);
            JsonElement r = doc.RootElement;
            return new LeaseRecord(r.GetProperty("term").GetUInt64(), r.GetProperty("holder").GetString() ?? "", r.GetProperty("renewals").GetUInt64());
        }
        catch (Exception e) when (e is JsonException or KeyNotFoundException or InvalidOperationException or FormatException)
        {
            throw new RocksDbException(StatusCode.Corruption, "malformed cluster lease: " + e.Message);
        }
    }
}

/// <summary>
/// Leader lease kept in the object store (<c>{prefix}cluster/LEASE</c>), changed only with conditional writes, so that at
/// most one node holds a given term. Expiry is judged from local monotonic clocks only, never from wall-clock times in
/// the object: the holder renews every third of the lease duration and gives up when it could not renew for 0.8 of it
/// (counted from the start of its last successful renewal); another node considers the lease expired only after seeing
/// the same version for 1.5 times the duration. The gap covers clock rate differences and request latency.
/// </summary>
internal sealed class CloudLease(IObjectStore store, string prefix, TimeSpan duration)
{
    private readonly string _key = CloudFileNames.ClusterPrefix(prefix) + "LEASE";
    private string? _observedVersion;
    private LeaseRecord? _observed;
    private long _observedSince;

    public string Key => _key;

    public TimeSpan Duration => duration;

    /// <summary>The newest lease seen.</summary>
    public LeaseRecord? Observed => _observed;

    /// <summary>Version of the newest lease seen.</summary>
    public string? ObservedVersion => _observedVersion;

    /// <summary>Reads the lease and returns true when it is expired (or absent): nobody renewed it for 1.5 x duration.</summary>
    public async ValueTask<bool> ObserveAsync(CancellationToken ct)
    {
        (byte[] Data, string Version)? current = await store.GetAsync(_key, ct).ConfigureAwait(false);
        long now = Stopwatch.GetTimestamp();
        if (current is null)
        {
            _observed = null;
            _observedVersion = null;
            return true;
        }
        if (current.Value.Version != _observedVersion)
        {
            _observedVersion = current.Value.Version;
            _observedSince = now;
            try
            {
                _observed = LeaseRecord.Decode(current.Value.Data);
            }
            catch (RocksDbException e) when (e.Code == StatusCode.Corruption)
            {
                // An unreadable lease (an object store that kept part of a write): its holder is unknown, so it is treated as
                // held until it has not changed for the takeover time, then replaced by a conditional write on this version.
                _observed = null;
                return false;
            }
            return _observed.Value.Holder.Length == 0; // released by its holder: free at once
        }
        if (_observed?.Holder.Length == 0) return true;
        return Stopwatch.GetElapsedTime(_observedSince, now) > duration * 1.5;
    }

    /// <summary>Takes the lease for <paramref name="term"/> if it is still the version last observed. Returns the new version or null.</summary>
    public async ValueTask<string?> TryAcquireAsync(ulong term, string nodeId, CancellationToken ct)
    {
        WriteCondition condition = _observedVersion is null ? WriteCondition.IfNotExists : WriteCondition.IfVersionMatches(_observedVersion);
        try
        {
            string v = await store.PutAsync(_key, new LeaseRecord(term, nodeId, 0).Encode(), condition, ct).ConfigureAwait(false);
            _observedVersion = v;
            _observed = new LeaseRecord(term, nodeId, 0);
            _observedSince = Stopwatch.GetTimestamp();
            return v;
        }
        catch (ObjectStoreException e) when (e.Kind is ObjectStoreErrorKind.PreconditionFailed or ObjectStoreErrorKind.NotFound)
        {
            return null;
        }
    }

    /// <summary>Gives a held lease up (planned shutdown or hand-over): other nodes may take over at once.</summary>
    public async ValueTask ReleaseAsync(ulong term, string version, CancellationToken ct)
    {
        try
        {
            await store.PutAsync(_key, new LeaseRecord(term, "", 0).Encode(), WriteCondition.IfVersionMatches(version), ct).ConfigureAwait(false);
        }
        catch (ObjectStoreException)
        {
            // lost already, or unreachable: the lease expires on its own
        }
    }

    /// <summary>Renews a held lease; returns the new version, or null when another node changed it (leadership lost).</summary>
    public async ValueTask<string?> TryRenewAsync(LeaseRecord held, string version, CancellationToken ct)
    {
        try
        {
            return await store.PutAsync(_key, held.Encode(), WriteCondition.IfVersionMatches(version), ct).ConfigureAwait(false);
        }
        catch (ObjectStoreException e) when (e.Kind is ObjectStoreErrorKind.PreconditionFailed or ObjectStoreErrorKind.NotFound)
        {
            return null;
        }
    }
}

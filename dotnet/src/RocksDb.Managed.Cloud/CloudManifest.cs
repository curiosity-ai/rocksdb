using System.Globalization;
using System.Text.Json;

namespace RocksDb.Managed.Cloud;

/// <summary>One writer epoch in the <see cref="CloudManifest"/>.</summary>
/// <param name="Epoch">Epoch number, strictly increasing.</param>
/// <param name="FirstFileNumber">Every file numbered at or above this (up to the next epoch's first number) was created by
/// this epoch's writer and is stored under its key prefix.</param>
/// <param name="Writer">Free-form id of the process that opened the epoch (diagnostics).</param>
/// <param name="CreatedUtc">When the epoch was opened.</param>
public readonly record struct CloudEpoch(ulong Epoch, ulong FirstFileNumber, string Writer, DateTimeOffset CreatedUtc)
{
    /// <summary>
    /// The MANIFEST this epoch's writer recovered from: <c>""</c> when it started an empty database (or uploaded its own
    /// CURRENT before the epoch was recorded, as migrations do), null when not recorded (epochs written by older versions).
    /// Until the epoch uploads its own CURRENT, its database state is exactly this MANIFEST, truncated to
    /// <see cref="BaseManifestSize"/>: anything a fenced writer uploaded after the new writer looked (a later CURRENT, more
    /// MANIFEST records) belongs to a lineage that lost and is never read.
    /// </summary>
    public string? BaseManifest { get; init; }

    /// <summary>The epoch whose key prefix holds <see cref="BaseManifest"/>.</summary>
    public ulong BaseEpoch { get; init; }

    /// <summary>How many bytes of <see cref="BaseManifest"/> the writer recovered from.</summary>
    public long BaseManifestSize { get; init; }
}

/// <summary>
/// The root object of a cloud database (<c>{prefix}CLOUDMANIFEST</c>): the list of writer epochs. Every time a writer
/// opens the database it appends an epoch with a conditional write (the version it read must still be current), which
/// fences off any older writer, and stores all files it creates under its own epoch's key prefix
/// (<c>{prefix}e000042/</c>). A file number therefore maps to exactly one object key, and a stale ("zombie") writer that
/// keeps running can never overwrite a file of the current writer.
/// </summary>
/// <remarks>
/// The object is small JSON so that it can be read and repaired by hand:
/// <c>{"format":1,"dbId":"...","epochs":[{"epoch":1,"firstFileNumber":0,"writer":"host-a","created":"...","baseManifest":""}]}</c>.
/// </remarks>
public sealed class CloudManifest
{
    /// <summary>Current format version.</summary>
    public const int FormatVersion = 1;

    private readonly CloudEpoch[] _epochs;

    /// <summary>Creates a manifest from its epochs (sorted by epoch, first file numbers non-decreasing).</summary>
    public CloudManifest(string dbId, IReadOnlyList<CloudEpoch> epochs)
    {
        ArgumentNullException.ThrowIfNull(dbId);
        ArgumentNullException.ThrowIfNull(epochs);
        if (epochs.Count == 0) throw new ArgumentException("a cloud manifest needs at least one epoch", nameof(epochs));
        _epochs = new CloudEpoch[epochs.Count];
        for (int i = 0; i < epochs.Count; i++)
        {
            _epochs[i] = epochs[i];
            if (i > 0 && (epochs[i].Epoch <= epochs[i - 1].Epoch || epochs[i].FirstFileNumber < epochs[i - 1].FirstFileNumber))
            {
                throw new ArgumentException("epochs must be increasing and their first file numbers non-decreasing", nameof(epochs));
            }
        }
        DbId = dbId;
    }

    /// <summary>The database id recorded when the cloud database was created (the IDENTITY at that time; may be empty).</summary>
    public string DbId { get; }

    /// <summary>All epochs, oldest first.</summary>
    public ReadOnlySpan<CloudEpoch> Epochs => _epochs;

    /// <summary>The newest epoch: the one whose writer currently owns the database.</summary>
    public CloudEpoch Current => _epochs[^1];

    /// <summary>The epoch that created file number <paramref name="fileNumber"/>.</summary>
    public ulong EpochOf(ulong fileNumber) => _epochs[IndexOf(fileNumber)].Epoch;

    /// <summary>Index of the newest epoch whose first file number is at or below <paramref name="fileNumber"/> (0 if none).</summary>
    private int IndexOf(ulong fileNumber)
    {
        CloudEpoch[] e = _epochs;
        int lo = 1, hi = e.Length; // first index in [1, Length) with FirstFileNumber > fileNumber, or Length
        while (lo < hi)
        {
            int mid = (lo + hi) >>> 1;
            if (e[mid].FirstFileNumber <= fileNumber) lo = mid + 1;
            else hi = mid;
        }
        return lo - 1;
    }

    /// <summary>
    /// Returns a copy without the epochs that created none of <paramref name="liveFileNumbers"/> (the newest epoch is always
    /// kept), or this instance when every epoch is still needed. Every live file number maps to the same epoch afterwards:
    /// removing an epoch only widens the range of the epoch before it, and no live number falls in a removed range.
    /// Numbers that do fall in a removed range now map to an epoch that does not hold them, so their objects become
    /// orphans (see <see cref="CloudStorageOptions.DeleteOrphansOnOpen"/>).
    /// </summary>
    public CloudManifest WithoutEpochsOwningNoneOf(IEnumerable<ulong> liveFileNumbers)
    {
        ArgumentNullException.ThrowIfNull(liveFileNumbers);
        var keep = new bool[_epochs.Length];
        keep[^1] = true;
        foreach (ulong n in liveFileNumbers) keep[IndexOf(n)] = true;
        var list = new List<CloudEpoch>(_epochs.Length);
        for (int i = 0; i < _epochs.Length; i++)
        {
            if (keep[i]) list.Add(_epochs[i]);
        }
        return list.Count == _epochs.Length ? this : new CloudManifest(DbId, list);
    }

    /// <summary>
    /// The union of this manifest's epochs and <paramref name="newer"/>'s (a newer version of the same CLOUDMANIFEST, which
    /// may have dropped epochs this one still lists). A reader keeps resolving the files of a state it still has open with
    /// it after a writer removed their epochs from the stored object. Returns <paramref name="newer"/> when it lists every
    /// epoch of this one, or when the two do not belong to one lineage.
    /// </summary>
    public CloudManifest MergedWith(CloudManifest newer)
    {
        ArgumentNullException.ThrowIfNull(newer);
        var byEpoch = new SortedDictionary<ulong, CloudEpoch>();
        foreach (CloudEpoch e in newer._epochs) byEpoch[e.Epoch] = e;
        int before = byEpoch.Count;
        foreach (CloudEpoch e in _epochs) byEpoch.TryAdd(e.Epoch, e);
        if (byEpoch.Count == before) return newer;
        CloudEpoch? previous = null;
        foreach (CloudEpoch e in byEpoch.Values)
        {
            if (previous is { } p && e.FirstFileNumber < p.FirstFileNumber) return newer;
            previous = e;
        }
        return new CloudManifest(newer.DbId, [.. byEpoch.Values]);
    }

    /// <summary>
    /// Returns a copy with a new epoch appended (number = current + 1) that recovered from <paramref name="baseManifest"/>
    /// (<c>""</c> for an empty database) stored under <paramref name="baseEpoch"/>, of which it read
    /// <paramref name="baseManifestSize"/> bytes.
    /// </summary>
    public CloudManifest WithNewEpoch(ulong firstFileNumber, string writer, DateTimeOffset now, ulong baseEpoch, string baseManifest, long baseManifestSize)
    {
        ArgumentNullException.ThrowIfNull(baseManifest);
        if (firstFileNumber < Current.FirstFileNumber) firstFileNumber = Current.FirstFileNumber;
        var list = new List<CloudEpoch>(_epochs.Length + 1);
        list.AddRange(_epochs);
        list.Add(new CloudEpoch(Current.Epoch + 1, firstFileNumber, writer, now)
        {
            BaseManifest = baseManifest,
            BaseEpoch = baseEpoch,
            BaseManifestSize = baseManifestSize,
        });
        return new CloudManifest(DbId, list);
    }

    /// <summary>Serializes to the JSON stored in the object store.</summary>
    public byte[] Encode()
    {
        using var ms = new MemoryStream();
        using (var w = new Utf8JsonWriter(ms, new JsonWriterOptions { Indented = true }))
        {
            w.WriteStartObject();
            w.WriteNumber("format", FormatVersion);
            w.WriteString("dbId", DbId);
            w.WriteStartArray("epochs");
            foreach (CloudEpoch e in _epochs)
            {
                w.WriteStartObject();
                w.WriteNumber("epoch", e.Epoch);
                w.WriteNumber("firstFileNumber", e.FirstFileNumber);
                w.WriteString("writer", e.Writer);
                w.WriteString("created", e.CreatedUtc.ToString("O", CultureInfo.InvariantCulture));
                if (e.BaseManifest is not null)
                {
                    w.WriteString("baseManifest", e.BaseManifest);
                    w.WriteNumber("baseEpoch", e.BaseEpoch);
                    w.WriteNumber("baseManifestSize", e.BaseManifestSize);
                }
                w.WriteEndObject();
            }
            w.WriteEndArray();
            w.WriteEndObject();
        }
        return ms.ToArray();
    }

    /// <summary>Parses the stored JSON; throws <see cref="RocksDbException"/> (Corruption) when malformed.</summary>
    public static CloudManifest Decode(ReadOnlySpan<byte> json)
    {
        try
        {
            var reader = new Utf8JsonReader(json);
            using JsonDocument doc = JsonDocument.ParseValue(ref reader);
            JsonElement root = doc.RootElement;
            int format = root.GetProperty("format").GetInt32();
            if (format != FormatVersion) throw new RocksDbException(StatusCode.NotSupported, "unsupported CLOUDMANIFEST format " + format);
            string dbId = root.TryGetProperty("dbId", out JsonElement id) ? id.GetString() ?? "" : "";
            var epochs = new List<CloudEpoch>();
            foreach (JsonElement e in root.GetProperty("epochs").EnumerateArray())
            {
                epochs.Add(new CloudEpoch(
                    e.GetProperty("epoch").GetUInt64(),
                    e.GetProperty("firstFileNumber").GetUInt64(),
                    e.TryGetProperty("writer", out JsonElement wr) ? wr.GetString() ?? "" : "",
                    e.TryGetProperty("created", out JsonElement c) && c.GetString() is { } s
                        ? DateTimeOffset.Parse(s, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind)
                        : default)
                {
                    BaseManifest = e.TryGetProperty("baseManifest", out JsonElement bm) ? bm.GetString() : null,
                    BaseEpoch = e.TryGetProperty("baseEpoch", out JsonElement be) ? be.GetUInt64() : 0,
                    BaseManifestSize = e.TryGetProperty("baseManifestSize", out JsonElement bs) ? bs.GetInt64() : 0,
                });
            }
            return new CloudManifest(dbId, epochs);
        }
        catch (Exception e) when (e is JsonException or KeyNotFoundException or InvalidOperationException or FormatException or ArgumentException)
        {
            throw new RocksDbException(StatusCode.Corruption, "malformed CLOUDMANIFEST: " + e.Message);
        }
    }
}

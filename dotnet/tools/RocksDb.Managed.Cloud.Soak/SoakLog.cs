using System.Diagnostics;
using Microsoft.Extensions.Logging;
using ZLogger;

namespace RocksDb.Managed.Cloud.Soak;

/// <summary>
/// Logging of the soak processes on ZLogger: entries are formatted into pooled UTF-8 buffers and written by a background
/// writer through a bounded queue (a writer blocks rather than the queue growing), so a burst of log lines cannot grow
/// the process's memory. Lines are <c>HH:mm:ss.fff message</c> in UTC; the console copy is prefixed with a tag.
/// </summary>
internal sealed class SoakLog : IDisposable
{
    private const int QueueCapacity = 8192;

    private readonly ILoggerFactory _factory;
    private readonly ILogger _logger;

    public SoakLog(string filePath, string? consoleTag)
    {
        _factory = LoggerFactory.Create(builder =>
        {
            builder.ClearProviders();
            builder.SetMinimumLevel(LogLevel.Information);
            builder.AddZLoggerFile(filePath, options =>
            {
                Configure(options);
                options.UsePlainTextFormatter(f => f.SetPrefixFormatter($"{0:HH:mm:ss.fff} ", static (in MessageTemplate t, in LogInfo info) => t.Format(info.Timestamp.Utc)));
            });
            if (consoleTag is not null)
            {
                builder.AddZLoggerConsole(options =>
                {
                    Configure(options);
                    options.UsePlainTextFormatter(f => f.SetPrefixFormatter($"[{0}] {1:HH:mm:ss.fff} ", (in MessageTemplate t, in LogInfo info) => t.Format(consoleTag, info.Timestamp.Utc)));
                });
            }
        });
        _logger = _factory.CreateLogger("soak");
    }

    private static void Configure(ZLoggerOptions options)
    {
        options.FullMode = BackgroundBufferFullMode.Block;
        options.BackgroundBufferCapacity = QueueCapacity;
    }

    public void Write(string message) => _logger.ZLogInformation($"{message}");

    /// <summary>Flushes the queue and closes the file.</summary>
    public void Dispose() => _factory.Dispose();
}

/// <summary>
/// Copies a child process's stdout or stderr to a file as raw bytes in fixed-size chunks. Unlike
/// <see cref="Process.BeginOutputReadLine"/>, which builds every line in a string first, memory stays bounded whatever
/// the child writes; a line longer than <see cref="LongLine"/> is reported once.
/// </summary>
internal static class OutputPump
{
    public const int LongLine = 1 << 20;

    public static Task CopyAsync(Stream source, FileStream destination, Lock destinationLock, Action<string>? onLongLine, string name) =>
        Task.Run(async () =>
        {
            byte[] buffer = new byte[16 * 1024];
            long lineLength = 0;
            bool reported = false;
            try
            {
                int n;
                while ((n = await source.ReadAsync(buffer).ConfigureAwait(false)) > 0)
                {
                    int lastNewline = buffer.AsSpan(0, n).LastIndexOf((byte)'\n');
                    lineLength = lastNewline < 0 ? lineLength + n : n - lastNewline - 1;
                    if (!reported && lineLength > LongLine)
                    {
                        reported = true;
                        onLongLine?.Invoke(name + " wrote a line longer than " + (LongLine >> 20) + " MiB");
                    }
                    lock (destinationLock) destination.Write(buffer, 0, n);
                }
            }
            catch (Exception e) when (e is IOException or ObjectDisposedException)
            {
                // the child is gone
            }
            lock (destinationLock)
            {
                try
                {
                    destination.Flush();
                }
                catch (ObjectDisposedException)
                {
                }
            }
        });
}

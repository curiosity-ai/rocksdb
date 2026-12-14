using RocksDb.Managed.Cloud.Soak;

// soak run --provider s3|azure|gcs [--duration 4h] [--base-port 20000] [--out dir] [--seed n] [--lease-ms 3000]
// soak node ...   (started by "run")
if (args.Length == 0 || args[0] is not ("run" or "node"))
{
    Console.Error.WriteLine("usage: RocksDb.Managed.Cloud.Soak run --provider s3|azure|gcs [--duration 4h] [--base-port 20000] [--out dir] [--seed n] [--lease-ms 3000]");
    return 2;
}
// A process that dies of an exception nobody catches (the runtime prints only "Out of memory." for an
// OutOfMemoryException) leaves its stack on stderr: where the soak tool itself fails is part of the result.
int reportedOom = 0;
AppDomain.CurrentDomain.FirstChanceException += (_, e) =>
{
    if (e.Exception is OutOfMemoryException && Interlocked.Exchange(ref reportedOom, 1) == 0)
    {
        try
        {
            Console.Error.WriteLine(DateTime.UtcNow.ToString("HH:mm:ss.fff", System.Globalization.CultureInfo.InvariantCulture) +
                " first-chance OutOfMemoryException: " + e.Exception.Message + " at\n" + Environment.StackTrace);
        }
        catch (Exception)
        {
        }
    }
};
AppDomain.CurrentDomain.UnhandledException += (_, e) =>
{
    try
    {
        Console.Error.WriteLine("unhandled exception: " + e.ExceptionObject);
    }
    catch (Exception)
    {
    }
};
var options = new Dictionary<string, string>(StringComparer.Ordinal);
for (int i = 1; i + 1 < args.Length; i += 2)
{
    if (!args[i].StartsWith("--", StringComparison.Ordinal)) throw new ArgumentException("expected --name value, got " + args[i]);
    options[args[i][2..]] = args[i + 1];
}
return args[0] == "node" ? await NodeHost.RunAsync(options) : await new Orchestrator(options).RunAsync();

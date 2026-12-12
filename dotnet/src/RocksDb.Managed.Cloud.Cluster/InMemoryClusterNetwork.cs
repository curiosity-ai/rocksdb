using System.Collections.Concurrent;

namespace RocksDb.Managed.Cloud.Cluster;

/// <summary>
/// An in-process <see cref="IClusterNetwork"/> for tests and single-process deployments: calls go straight to the target
/// node's handlers. Nodes can be cut off (<see cref="Isolate"/>) to simulate network partitions and crashes.
/// </summary>
public sealed class InMemoryClusterNetwork
{
    private readonly ConcurrentDictionary<string, CloudClusterNode> _nodes = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, bool> _isolated = new(StringComparer.Ordinal);

    /// <summary>The network as seen by <paramref name="nodeId"/> (pass it to <see cref="CloudClusterNode.StartAsync"/>).</summary>
    public IClusterNetwork For(string nodeId) => new View(this, nodeId);

    /// <summary>Makes a started node reachable.</summary>
    public void Register(CloudClusterNode node) => _nodes[node.NodeId] = node;

    /// <summary>Removes a node (it is unreachable afterwards).</summary>
    public void Unregister(string nodeId) => _nodes.TryRemove(nodeId, out _);

    /// <summary>Cuts <paramref name="nodeId"/> off: no calls to or from it get through.</summary>
    public void Isolate(string nodeId) => _isolated[nodeId] = true;

    /// <summary>Reconnects an isolated node.</summary>
    public void Heal(string nodeId) => _isolated.TryRemove(nodeId, out _);

    private CloudClusterNode Route(string from, string to)
    {
        if (_isolated.ContainsKey(from) || _isolated.ContainsKey(to) || !_nodes.TryGetValue(to, out CloudClusterNode? node))
        {
            throw new IOException("node " + to + " is unreachable from " + from);
        }
        return node;
    }

    private sealed class View(InMemoryClusterNetwork network, string self) : IClusterNetwork
    {
        public IClusterPeerClient GetClient(string nodeId) => new Client(network, self, nodeId);
    }

    private sealed class Client(InMemoryClusterNetwork network, string from, string to) : IClusterPeerClient
    {
        public async ValueTask<AppendWalResponse> AppendWalAsync(AppendWalRequest request, CancellationToken cancellationToken)
        {
            await Task.Yield();
            return await network.Route(from, to).HandleAppendWalAsync(request, cancellationToken).ConfigureAwait(false);
        }

        public async ValueTask<PrepareResponse> PrepareAsync(PrepareRequest request, CancellationToken cancellationToken)
        {
            await Task.Yield();
            return await network.Route(from, to).HandlePrepareAsync(request, cancellationToken).ConfigureAwait(false);
        }

        public async ValueTask<ReadWalResponse> ReadWalAsync(ReadWalRequest request, CancellationToken cancellationToken)
        {
            await Task.Yield();
            return await network.Route(from, to).HandleReadWalAsync(request, cancellationToken).ConfigureAwait(false);
        }
    }
}

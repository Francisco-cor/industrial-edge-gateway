using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;

namespace G3.Tests;

/// <summary>
/// In-process TCP fault-injection proxy (Toxiproxy equivalent for zero-Docker CI):
/// forwards traffic to a target TCP endpoint and allows instant hard network cuts
/// (dropping active sockets and refusing new ones) and restoration.
/// </summary>
internal sealed class TcpFaultProxy : IAsyncDisposable
{
    private readonly string _upstreamHost;
    private readonly int _upstreamPort;
    private readonly ConcurrentDictionary<Guid, (TcpClient Downstream, TcpClient Upstream)> _activePairs = new();

    private TcpListener? _listener;
    private CancellationTokenSource? _cts;
    private Task? _acceptLoop;
    private volatile bool _isOffline;

    public int ListenPort { get; private set; }
    public bool IsOffline => _isOffline;

    public TcpFaultProxy(string upstreamHost, int upstreamPort)
    {
        _upstreamHost = upstreamHost;
        _upstreamPort = upstreamPort;
    }

    public Task StartAsync(CancellationToken ct = default)
    {
        _cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        _listener = new TcpListener(IPAddress.Loopback, 0);
        _listener.Start();
        ListenPort = ((IPEndPoint)_listener.LocalEndpoint).Port;
        _acceptLoop = Task.Run(() => AcceptLoopAsync(_cts.Token), CancellationToken.None);
        return Task.CompletedTask;
    }

    public void SetOffline(bool offline)
    {
        _isOffline = offline;
        if (offline)
        {
            CutActiveConnections();
        }
    }

    public void CutActiveConnections()
    {
        foreach (var (id, pair) in _activePairs)
        {
            if (_activePairs.TryRemove(id, out _))
            {
                try
                {
                    // Abort with RST (LingerState 0) to simulate sudden cable/network cut -> triggers broker LWT!
                    pair.Downstream.Client.LingerState = new LingerOption(true, 0);
                    pair.Upstream.Client.LingerState = new LingerOption(true, 0);
                }
                catch
                {
                    // Ignore socket option errors.
                }

                try { pair.Downstream.Dispose(); } catch { }
                try { pair.Upstream.Dispose(); } catch { }
            }
        }
    }

    private async Task AcceptLoopAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested && _listener is not null)
        {
            TcpClient? downstream = null;
            try
            {
                downstream = await _listener.AcceptTcpClientAsync(ct);
                if (_isOffline)
                {
                    downstream.Dispose();
                    continue;
                }

                var upstream = new TcpClient { NoDelay = true };
                await upstream.ConnectAsync(_upstreamHost, _upstreamPort, ct);
                downstream.NoDelay = true;

                var id = Guid.NewGuid();
                _activePairs[id] = (downstream, upstream);
                _ = Task.Run(() => BridgeAsync(id, downstream, upstream, ct), CancellationToken.None);
            }
            catch (OperationCanceledException)
            {
                downstream?.Dispose();
                break;
            }
            catch
            {
                downstream?.Dispose();
            }
        }
    }

    private async Task BridgeAsync(Guid id, TcpClient downstream, TcpClient upstream, CancellationToken ct)
    {
        try
        {
            await using var ds = downstream.GetStream();
            await using var us = upstream.GetStream();

            var c2s = PumpAsync(ds, us, ct);
            var s2c = PumpAsync(us, ds, ct);
            await Task.WhenAll(c2s, s2c);
        }
        catch
        {
            // Expected on abrupt cut.
        }
        finally
        {
            _activePairs.TryRemove(id, out _);
            try { downstream.Dispose(); } catch { }
            try { upstream.Dispose(); } catch { }
        }
    }

    private async Task PumpAsync(NetworkStream source, NetworkStream dest, CancellationToken ct)
    {
        var buffer = new byte[8192];
        try
        {
            while (!ct.IsCancellationRequested && !_isOffline)
            {
                var n = await source.ReadAsync(buffer, ct);
                if (n == 0 || _isOffline)
                {
                    break;
                }

                await dest.WriteAsync(buffer.AsMemory(0, n), ct);
            }
        }
        catch
        {
            // Expected when the fault proxy aborts the TCP socket.
        }
    }

    public async ValueTask DisposeAsync()
    {
        _isOffline = true;
        CutActiveConnections();
        if (_cts is not null)
        {
            await _cts.CancelAsync();
        }

        _listener?.Stop();
        if (_acceptLoop is not null)
        {
            try { await _acceptLoop; } catch { }
        }

        _cts?.Dispose();
    }
}

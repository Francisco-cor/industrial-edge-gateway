using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using G3.Simulator.Physics;

namespace G3.Simulator.Modbus;

/// <summary>
/// Read-only Modbus TCP simulator server (FC03 Holding Registers, FC04 Input Registers).
/// Rejects write function codes with Modbus Exception 0x01 (Illegal Function).
/// </summary>
public sealed class PlantModbusServer : IAsyncDisposable
{
    private readonly InjectionLineSimulation _simulation;
    private readonly IPAddress _bindAddress;
    private readonly int _requestedPort;
    private readonly ConcurrentDictionary<Guid, TcpClient> _clients = new();

    private TcpListener? _listener;
    private CancellationTokenSource? _cts;
    private Task? _acceptLoop;
    private long _requestsServed;

    public int BoundPort { get; private set; }
    public bool IsRunning { get; private set; }
    public long RequestsServed => Interlocked.Read(ref _requestsServed);

    public PlantModbusServer(InjectionLineSimulation simulation, int port = 5020, IPAddress? bindAddress = null)
    {
        _simulation = simulation;
        _requestedPort = port;
        _bindAddress = bindAddress ?? IPAddress.Loopback;
    }

    public Task StartAsync(CancellationToken cancellationToken = default)
    {
        if (IsRunning)
        {
            return Task.CompletedTask;
        }

        _cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        _listener = new TcpListener(_bindAddress, _requestedPort);
        _listener.Server.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.ReuseAddress, true);
        _listener.Start();
        BoundPort = ((IPEndPoint)_listener.LocalEndpoint).Port;
        IsRunning = true;
        _acceptLoop = Task.Run(() => AcceptLoopAsync(_cts.Token), CancellationToken.None);
        return Task.CompletedTask;
    }

    public async Task StopAsync()
    {
        if (!IsRunning)
        {
            return;
        }

        IsRunning = false;
        if (_cts is not null)
        {
            await _cts.CancelAsync();
        }

        _listener?.Stop();

        foreach (var (id, client) in _clients)
        {
            if (_clients.TryRemove(id, out _))
            {
                try
                {
                    client.Close();
                    client.Dispose();
                }
                catch
                {
                    // Ignore teardown errors during simulated PLC crash.
                }
            }
        }

        if (_acceptLoop is not null)
        {
            try
            {
                await _acceptLoop;
            }
            catch
            {
                // Expected on shutdown.
            }
        }

        _cts?.Dispose();
        _cts = null;
        _listener = null;
        _acceptLoop = null;
    }

    private async Task AcceptLoopAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested && _listener is not null)
        {
            try
            {
                var client = await _listener.AcceptTcpClientAsync(ct);
                client.NoDelay = true;
                var id = Guid.NewGuid();
                _clients[id] = client;
                _ = Task.Run(() => HandleClientAsync(id, client, ct), CancellationToken.None);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (ObjectDisposedException)
            {
                break;
            }
            catch (SocketException)
            {
                if (ct.IsCancellationRequested)
                {
                    break;
                }
            }
        }
    }

    private async Task HandleClientAsync(Guid id, TcpClient client, CancellationToken ct)
    {
        try
        {
            await using var stream = client.GetStream();
            var mbap = new byte[7];

            while (!ct.IsCancellationRequested)
            {
                var read = await ReadExactOrZeroAsync(stream, mbap, ct);
                if (read == 0)
                {
                    break;
                }

                var txId = BinaryPrimitives.ReadUInt16BigEndian(mbap.AsSpan(0, 2));
                var length = BinaryPrimitives.ReadUInt16BigEndian(mbap.AsSpan(4, 2));
                var unitId = mbap[6];

                if (length < 2 || length > 253)
                {
                    break;
                }

                var pduLen = length - 1;
                var pdu = new byte[pduLen];
                if (await ReadExactOrZeroAsync(stream, pdu, ct) == 0)
                {
                    break;
                }

                Interlocked.Increment(ref _requestsServed);
                var response = ProcessPdu(txId, unitId, pdu);
                await stream.WriteAsync(response, ct);
            }
        }
        catch
        {
            // Client disconnected or server stopped.
        }
        finally
        {
            _clients.TryRemove(id, out _);
            client.Dispose();
        }
    }

    private byte[] ProcessPdu(ushort txId, byte unitId, ReadOnlySpan<byte> pdu)
    {
        var functionCode = pdu[0];
        if (functionCode is not (0x03 or 0x04))
        {
            return BuildExceptionFrame(txId, unitId, functionCode, exceptionCode: 0x01);
        }

        if (pdu.Length < 5)
        {
            return BuildExceptionFrame(txId, unitId, functionCode, exceptionCode: 0x03);
        }

        var startAddress = BinaryPrimitives.ReadUInt16BigEndian(pdu.Slice(1, 2));
        var quantity = BinaryPrimitives.ReadUInt16BigEndian(pdu.Slice(3, 2));

        if (quantity is 0 or > 125)
        {
            return BuildExceptionFrame(txId, unitId, functionCode, exceptionCode: 0x03);
        }

        var registers = BuildRegisterMap(_simulation.Current);
        if (startAddress + quantity > registers.Length)
        {
            return BuildExceptionFrame(txId, unitId, functionCode, exceptionCode: 0x02);
        }

        var byteCount = quantity * 2;
        var response = new byte[9 + byteCount];
        BinaryPrimitives.WriteUInt16BigEndian(response.AsSpan(0, 2), txId);
        BinaryPrimitives.WriteUInt16BigEndian(response.AsSpan(2, 2), 0);
        BinaryPrimitives.WriteUInt16BigEndian(response.AsSpan(4, 2), (ushort)(3 + byteCount));
        response[6] = unitId;
        response[7] = functionCode;
        response[8] = (byte)byteCount;

        for (var i = 0; i < quantity; i++)
        {
            BinaryPrimitives.WriteUInt16BigEndian(
                response.AsSpan(9 + (i * 2), 2),
                registers[startAddress + i]);
        }

        return response;
    }

    private static ushort[] BuildRegisterMap(PlantSnapshot snap)
    {
        var size = Math.Max(100, 100 + snap.BenchmarkRegisters.Length);
        var regs = new ushort[size];

        // HR 0..9: iny01
        regs[0] = (ushort)snap.Iny01.State;
        regs[1] = ScaleToUInt16(snap.Iny01.MotorVibrationRms, 0, 25, 0, 10000);
        regs[2] = ScaleToUInt16(snap.Iny01.MotorTemperatureC, 0, 150, 0, 10000);
        regs[3] = (ushort)(snap.Iny01.GoodParts & 0xFFFF);
        regs[4] = (ushort)(snap.Iny01.ScrapParts & 0xFFFF);
        regs[5] = ScaleToUInt16(snap.Iny01.PumpTemperatureC, 0, 150, 0, 10000);
        regs[6] = ScaleToUInt16(snap.Iny01.PumpCurrentA, 0, 100, 0, 10000);
        regs[7] = (ushort)Math.Clamp((int)(snap.Iny01.LastCycleTimeSeconds * 100), 0, 65535);
        regs[8] = (ushort)Math.Clamp((int)snap.Iny01.RunningSeconds, 0, 65535);
        regs[9] = (ushort)(snap.Tick & 0xFFFF);

        // HR 10..19: iny02
        regs[10] = (ushort)snap.Iny02.State;
        regs[11] = ScaleToUInt16(snap.Iny02.PumpTemperatureC, 0, 150, 0, 10000);
        regs[12] = ScaleToUInt16(snap.Iny02.PumpCurrentA, 0, 100, 0, 10000);
        regs[13] = (ushort)(snap.Iny02.GoodParts & 0xFFFF);
        regs[14] = (ushort)(snap.Iny02.ScrapParts & 0xFFFF);
        regs[15] = ScaleToUInt16(snap.Iny02.MotorVibrationRms, 0, 25, 0, 10000);
        regs[16] = ScaleToUInt16(snap.Iny02.MotorTemperatureC, 0, 150, 0, 10000);
        regs[17] = (ushort)Math.Clamp((int)(snap.Iny02.LastCycleTimeSeconds * 100), 0, 65535);
        regs[18] = (ushort)Math.Clamp((int)snap.Iny02.RunningSeconds, 0, 65535);
        regs[19] = (ushort)(snap.Tick & 0xFFFF);

        // HR 20..29: iny03
        regs[20] = (ushort)snap.Iny03.State;
        regs[21] = ScaleToUInt16(snap.Iny03.MotorVibrationRms, 0, 25, 0, 10000);
        regs[22] = ScaleToUInt16(snap.Iny03.MotorTemperatureC, 0, 150, 0, 10000);
        regs[23] = (ushort)(snap.Iny03.GoodParts & 0xFFFF);
        regs[24] = (ushort)(snap.Iny03.ScrapParts & 0xFFFF);
        regs[25] = ScaleToUInt16(snap.Iny03.PumpTemperatureC, 0, 150, 0, 10000);
        regs[26] = ScaleToUInt16(snap.Iny03.PumpCurrentA, 0, 100, 0, 10000);
        regs[27] = (ushort)Math.Clamp((int)(snap.Iny03.LastCycleTimeSeconds * 100), 0, 65535);
        regs[28] = (ushort)Math.Clamp((int)snap.Iny03.RunningSeconds, 0, 65535);
        regs[29] = (ushort)(snap.Tick & 0xFFFF);

        // HR 100+: benchmark registers
        for (var i = 0; i < snap.BenchmarkRegisters.Length; i++)
        {
            regs[100 + i] = snap.BenchmarkRegisters[i];
        }

        return regs;
    }

    private static ushort ScaleToUInt16(double value, double engMin, double engMax, double rawMin, double rawMax)
    {
        var norm = Math.Clamp((value - engMin) / (engMax - engMin), 0.0, 1.0);
        return (ushort)Math.Round(rawMin + (norm * (rawMax - rawMin)));
    }

    private static byte[] BuildExceptionFrame(ushort txId, byte unitId, byte functionCode, byte exceptionCode)
    {
        var frame = new byte[9];
        BinaryPrimitives.WriteUInt16BigEndian(frame.AsSpan(0, 2), txId);
        BinaryPrimitives.WriteUInt16BigEndian(frame.AsSpan(2, 2), 0);
        BinaryPrimitives.WriteUInt16BigEndian(frame.AsSpan(4, 2), 3);
        frame[6] = unitId;
        frame[7] = (byte)(functionCode | 0x80);
        frame[8] = exceptionCode;
        return frame;
    }

    private static async Task<int> ReadExactOrZeroAsync(NetworkStream stream, byte[] buffer, CancellationToken ct)
    {
        var offset = 0;
        while (offset < buffer.Length)
        {
            var n = await stream.ReadAsync(buffer.AsMemory(offset, buffer.Length - offset), ct);
            if (n == 0)
            {
                return 0;
            }

            offset += n;
        }

        return offset;
    }

    public async ValueTask DisposeAsync()
    {
        await StopAsync();
    }
}

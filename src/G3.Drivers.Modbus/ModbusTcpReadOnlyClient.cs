using System.Buffers.Binary;
using System.Net.Sockets;
using G3.Core.Models;

namespace G3.Drivers.Modbus;

/// <summary>
/// Strictly read-only Modbus TCP client (ADR-303 / IEC 62443 read-only by design).
/// Only supports FC03 (Read Holding Registers) and FC04 (Read Input Registers);
/// no write function codes exist in this client.
/// </summary>
public sealed class ModbusTcpReadOnlyClient : IDisposable
{
    private readonly string _host;
    private readonly int _port;
    private readonly TimeSpan _timeout;
    private readonly SemaphoreSlim _ioLock = new(1, 1);

    private TcpClient? _client;
    private NetworkStream? _stream;
    private ushort _transactionId;

    public bool IsConnected => _client is { Connected: true } && _stream is not null;

    public ModbusTcpReadOnlyClient(string host, int port, TimeSpan timeout)
    {
        _host = host;
        _port = port;
        _timeout = timeout;
    }

    public async Task ConnectAsync(CancellationToken cancellationToken)
    {
        Disconnect();

        var client = new TcpClient { NoDelay = true };
        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeoutCts.CancelAfter(_timeout);

        try
        {
            await client.ConnectAsync(_host, _port, timeoutCts.Token);
            _client = client;
            _stream = client.GetStream();
        }
        catch
        {
            client.Dispose();
            throw;
        }
    }

    public async Task<ushort[]> ReadRegistersAsync(
        byte unitId,
        ModbusRegisterArea area,
        ushort startAddress,
        ushort quantity,
        CancellationToken cancellationToken)
    {
        if (quantity is 0 or > RegisterBatchPlanner.SpecMaxRegistersPerRead)
        {
            throw new ArgumentOutOfRangeException(nameof(quantity), "Modbus read quantity must be 1..125.");
        }

        await _ioLock.WaitAsync(cancellationToken);
        try
        {
            if (_stream is null || _client is null || !_client.Connected)
            {
                throw new IOException("Modbus TCP client is not connected.");
            }

            var functionCode = area switch
            {
                ModbusRegisterArea.HoldingRegister => (byte)0x03,
                ModbusRegisterArea.InputRegister => (byte)0x04,
                _ => throw new NotSupportedException($"Unsupported read-only Modbus area: {area}")
            };

            var txId = ++_transactionId;
            var request = new byte[12];
            BinaryPrimitives.WriteUInt16BigEndian(request.AsSpan(0, 2), txId);
            BinaryPrimitives.WriteUInt16BigEndian(request.AsSpan(2, 2), 0);
            BinaryPrimitives.WriteUInt16BigEndian(request.AsSpan(4, 2), 6);
            request[6] = unitId;
            request[7] = functionCode;
            BinaryPrimitives.WriteUInt16BigEndian(request.AsSpan(8, 2), startAddress);
            BinaryPrimitives.WriteUInt16BigEndian(request.AsSpan(10, 2), quantity);

            using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            timeoutCts.CancelAfter(_timeout);

            await _stream.WriteAsync(request, timeoutCts.Token);

            var header = new byte[9];
            await _stream.ReadExactlyAsync(header, timeoutCts.Token);

            var respTxId = BinaryPrimitives.ReadUInt16BigEndian(header.AsSpan(0, 2));
            if (respTxId != txId)
            {
                throw new IOException($"Modbus transaction ID mismatch: expected {txId}, got {respTxId}.");
            }

            var respFc = header[7];
            if ((respFc & 0x80) != 0)
            {
                throw new IOException($"Modbus exception response: function=0x{respFc:X2}, code=0x{header[8]:X2}.");
            }

            if (respFc != functionCode)
            {
                throw new IOException($"Unexpected Modbus function code 0x{respFc:X2} (expected 0x{functionCode:X2}).");
            }

            var byteCount = header[8];
            var expectedBytes = quantity * 2;
            if (byteCount != expectedBytes)
            {
                throw new IOException($"Unexpected Modbus byte count {byteCount} (expected {expectedBytes}).");
            }

            var payload = new byte[expectedBytes];
            await _stream.ReadExactlyAsync(payload, timeoutCts.Token);

            var values = new ushort[quantity];
            for (var i = 0; i < quantity; i++)
            {
                values[i] = BinaryPrimitives.ReadUInt16BigEndian(payload.AsSpan(i * 2, 2));
            }

            return values;
        }
        finally
        {
            _ioLock.Release();
        }
    }

    public void Disconnect()
    {
        try
        {
            _stream?.Dispose();
        }
        catch
        {
            // Ignore close errors.
        }

        try
        {
            _client?.Dispose();
        }
        catch
        {
            // Ignore close errors.
        }

        _stream = null;
        _client = null;
    }

    public void Dispose()
    {
        Disconnect();
        _ioLock.Dispose();
    }
}

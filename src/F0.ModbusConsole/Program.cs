using System.Buffers.Binary;
using System.Net.Sockets;

// F0 - Universitario: lectura directa de 10 holding registers Modbus TCP cada 1 s.
// Sin reconexión, sin configuración declarativa.
var host = args.Length > 0 ? args[0] : "127.0.0.1";
var port = args.Length > 1 && int.TryParse(args[1], out var p) ? p : 502;
const byte unitId = 1;
const ushort startAddress = 0;
const ushort registerCount = 10;

Console.WriteLine($"[F0] Conectando a OpenPLC Modbus TCP en {host}:{port}...");
using var tcp = new TcpClient();
await tcp.ConnectAsync(host, port);
await using var stream = tcp.GetStream();

ushort transactionId = 0;
var request = new byte[12];
var header = new byte[9];
var payload = new byte[registerCount * 2];

while (true)
{
    transactionId++;
    // MBAP header (7 bytes) + PDU FC 0x03 Read Holding Registers (5 bytes)
    BinaryPrimitives.WriteUInt16BigEndian(request.AsSpan(0, 2), transactionId);
    BinaryPrimitives.WriteUInt16BigEndian(request.AsSpan(2, 2), 0); // Protocol ID = 0 (Modbus)
    BinaryPrimitives.WriteUInt16BigEndian(request.AsSpan(4, 2), 6); // Length = UnitId + PDU
    request[6] = unitId;
    request[7] = 0x03; // Read Holding Registers
    BinaryPrimitives.WriteUInt16BigEndian(request.AsSpan(8, 2), startAddress);
    BinaryPrimitives.WriteUInt16BigEndian(request.AsSpan(10, 2), registerCount);

    await stream.WriteAsync(request);
    await stream.ReadExactlyAsync(header);

    var functionCode = header[7];
    if ((functionCode & 0x80) != 0)
    {
        throw new InvalidOperationException($"Excepción Modbus: código {header[8]}");
    }

    var byteCount = header[8];
    if (byteCount != registerCount * 2)
    {
        throw new InvalidOperationException($"Cantidad de bytes inesperada: {byteCount}");
    }

    await stream.ReadExactlyAsync(payload);

    var values = new ushort[registerCount];
    for (var i = 0; i < registerCount; i++)
    {
        values[i] = BinaryPrimitives.ReadUInt16BigEndian(payload.AsSpan(i * 2, 2));
    }

    Console.WriteLine($"{DateTimeOffset.UtcNow:O} | HR[0..9] = [{string.Join(", ", values)}]");
    await Task.Delay(TimeSpan.FromSeconds(1));
}

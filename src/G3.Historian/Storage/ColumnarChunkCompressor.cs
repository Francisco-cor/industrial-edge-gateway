using System.Buffers.Binary;
using System.IO.Compression;

namespace G3.Historian.Storage;

public readonly record struct RawTimeSeriesPoint(long TimestampMs, long Seq, double Value, byte Quality);

/// <summary>
/// Columnar time-series chunk compressor modeled after TimescaleDB columnar compression:
/// delta-of-delta timestamps + delta sequences + quantized/XOR double values + Brotli compression.
/// </summary>
public static class ColumnarChunkCompressor
{
    public const int RawPointBytes = 25; // 8 (ts) + 8 (seq) + 8 (double) + 1 (quality)

    public static byte[] Compress(IReadOnlyList<RawTimeSeriesPoint> points)
    {
        using var output = new MemoryStream();
        using (var brotli = new BrotliStream(output, CompressionLevel.Optimal, leaveOpen: true))
        using (var writer = new BinaryWriter(brotli))
        {
            writer.Write(points.Count);
            if (points.Count == 0)
            {
                brotli.Flush();
                return output.ToArray();
            }

            // Column 1: Delta-of-delta timestamps (ZigZag varint)
            long prevTs = 0;
            long prevDelta = 0;
            for (var i = 0; i < points.Count; i++)
            {
                var ts = points[i].TimestampMs;
                var delta = ts - prevTs;
                var dod = i == 0 ? ts : delta - prevDelta;
                WriteVarInt(writer, ZigZagEncode(dod));
                prevDelta = i == 0 ? 0 : delta;
                prevTs = ts;
            }

            // Column 2: Delta sequence numbers
            long prevSeq = 0;
            for (var i = 0; i < points.Count; i++)
            {
                var seq = points[i].Seq;
                WriteVarInt(writer, ZigZagEncode(seq - prevSeq));
                prevSeq = seq;
            }

            // Column 3: XOR-encoded IEEE-754 doubles (Gorilla-style)
            ulong prevBits = 0;
            Span<byte> xorBuf = stackalloc byte[8];
            for (var i = 0; i < points.Count; i++)
            {
                var bits = BitConverter.DoubleToUInt64Bits(points[i].Value);
                var xor = bits ^ prevBits;
                BinaryPrimitives.WriteUInt64LittleEndian(xorBuf, xor);
                writer.Write(xorBuf);
                prevBits = bits;
            }

            // Column 4: Quality bytes
            for (var i = 0; i < points.Count; i++)
            {
                writer.Write(points[i].Quality);
            }
        }

        return output.ToArray();
    }

    public static IReadOnlyList<RawTimeSeriesPoint> Decompress(ReadOnlySpan<byte> compressed)
    {
        using var input = new MemoryStream(compressed.ToArray());
        using var brotli = new BrotliStream(input, CompressionMode.Decompress);
        using var reader = new BinaryReader(brotli);

        var count = reader.ReadInt32();
        if (count == 0)
        {
            return [];
        }

        var timestamps = new long[count];
        long prevTs = 0;
        long prevDelta = 0;
        for (var i = 0; i < count; i++)
        {
            var dod = ZigZagDecode(ReadVarInt(reader));
            if (i == 0)
            {
                timestamps[0] = dod;
                prevTs = dod;
                prevDelta = 0;
            }
            else
            {
                var delta = prevDelta + dod;
                var ts = prevTs + delta;
                timestamps[i] = ts;
                prevDelta = delta;
                prevTs = ts;
            }
        }

        var seqs = new long[count];
        long prevSeq = 0;
        for (var i = 0; i < count; i++)
        {
            var seq = prevSeq + ZigZagDecode(ReadVarInt(reader));
            seqs[i] = seq;
            prevSeq = seq;
        }

        var values = new double[count];
        ulong prevBits = 0;
        for (var i = 0; i < count; i++)
        {
            var xor = reader.ReadUInt64();
            var bits = prevBits ^ xor;
            values[i] = BitConverter.UInt64BitsToDouble(bits);
            prevBits = bits;
        }

        var result = new RawTimeSeriesPoint[count];
        for (var i = 0; i < count; i++)
        {
            var quality = reader.ReadByte();
            result[i] = new RawTimeSeriesPoint(timestamps[i], seqs[i], values[i], quality);
        }

        return result;
    }

    private static ulong ZigZagEncode(long value) => (ulong)((value << 1) ^ (value >> 63));
    private static long ZigZagDecode(ulong value) => (long)(value >> 1) ^ -(long)(value & 1);

    private static void WriteVarInt(BinaryWriter writer, ulong value)
    {
        while (value >= 0x80)
        {
            writer.Write((byte)((value & 0x7F) | 0x80));
            value >>= 7;
        }

        writer.Write((byte)value);
    }

    private static ulong ReadVarInt(BinaryReader reader)
    {
        ulong result = 0;
        var shift = 0;
        while (true)
        {
            var b = reader.ReadByte();
            result |= (ulong)(b & 0x7F) << shift;
            if ((b & 0x80) == 0)
            {
                return result;
            }

            shift += 7;
        }
    }
}

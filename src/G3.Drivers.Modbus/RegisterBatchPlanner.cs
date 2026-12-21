using System.Globalization;
using G3.Core.Models;

namespace G3.Drivers.Modbus;

public sealed record PlannedTagRegister(
    TagDefinition Tag,
    ushort StartAddress,
    ushort RegisterCount);

public sealed record RegisterBatch(
    ModbusRegisterArea Area,
    ushort StartAddress,
    ushort RegisterCount,
    IReadOnlyList<PlannedTagRegister> Tags);

/// <summary>
/// Groups Modbus tags of the same register area into contiguous read batches
/// to minimize TCP round-trips and PLC load (ADR-303).
/// </summary>
public static class RegisterBatchPlanner
{
    public const int SpecMaxRegistersPerRead = 125;

    public static IReadOnlyList<RegisterBatch> Plan(
        IEnumerable<TagDefinition> tags,
        int maxBatchRegisters = 120,
        int maxBatchGap = 8)
    {
        var effectiveMax = Math.Clamp(maxBatchRegisters, 1, SpecMaxRegistersPerRead);
        var effectiveGap = Math.Max(0, maxBatchGap);

        var planned = tags
            .Select(t => new PlannedTagRegister(t, ParseAddress(t.Address), GetRegisterWidth(t.DataType)))
            .GroupBy(p => p.Tag.ModbusArea);

        var batches = new List<RegisterBatch>();

        foreach (var group in planned)
        {
            var sorted = group
                .OrderBy(p => p.StartAddress)
                .ThenBy(p => p.RegisterCount)
                .ToList();

            if (sorted.Count == 0)
            {
                continue;
            }

            var currentTags = new List<PlannedTagRegister> { sorted[0] };
            int batchStart = sorted[0].StartAddress;
            int batchEnd = sorted[0].StartAddress + sorted[0].RegisterCount;

            for (var i = 1; i < sorted.Count; i++)
            {
                var next = sorted[i];
                int nextStart = next.StartAddress;
                int nextEnd = nextStart + next.RegisterCount;
                var gap = Math.Max(0, nextStart - batchEnd);
                var candidateEnd = Math.Max(batchEnd, nextEnd);
                var candidateSpan = candidateEnd - batchStart;

                if (gap <= effectiveGap && candidateSpan <= effectiveMax)
                {
                    currentTags.Add(next);
                    batchEnd = candidateEnd;
                }
                else
                {
                    batches.Add(new RegisterBatch(
                        group.Key,
                        (ushort)batchStart,
                        (ushort)(batchEnd - batchStart),
                        currentTags));

                    currentTags = [next];
                    batchStart = nextStart;
                    batchEnd = nextEnd;
                }
            }

            batches.Add(new RegisterBatch(
                group.Key,
                (ushort)batchStart,
                (ushort)(batchEnd - batchStart),
                currentTags));
        }

        return batches;
    }

    public static ushort ParseAddress(string address)
    {
        if (ushort.TryParse(address.Trim(), NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsed))
        {
            return parsed;
        }

        throw new FormatException($"Invalid Modbus register address '{address}'. Expected an unsigned 16-bit integer (0..65535).");
    }

    public static ushort GetRegisterWidth(TagDataType dataType) =>
        dataType switch
        {
            TagDataType.Int16 or TagDataType.UInt16 or TagDataType.Boolean => 1,
            TagDataType.Int32 or TagDataType.UInt32 or TagDataType.Float32 => 2,
            TagDataType.Float64 => 4,
            _ => throw new NotSupportedException($"Modbus driver does not support data type '{dataType}'.")
        };

    public static object DecodeValue(ReadOnlySpan<ushort> batchRegisters, int offset, TagDefinition tag)
    {
        return tag.DataType switch
        {
            TagDataType.UInt16 => batchRegisters[offset],
            TagDataType.Int16 => unchecked((short)batchRegisters[offset]),
            TagDataType.Boolean => batchRegisters[offset] != 0,
            TagDataType.UInt32 => CombineUInt32(batchRegisters[offset], batchRegisters[offset + 1], tag.WordSwap),
            TagDataType.Int32 => unchecked((int)CombineUInt32(batchRegisters[offset], batchRegisters[offset + 1], tag.WordSwap)),
            TagDataType.Float32 => BitConverter.UInt32BitsToSingle(CombineUInt32(batchRegisters[offset], batchRegisters[offset + 1], tag.WordSwap)),
            TagDataType.Float64 => DecodeFloat64(batchRegisters.Slice(offset, 4), tag.WordSwap),
            _ => throw new NotSupportedException($"Modbus driver does not support data type '{tag.DataType}'.")
        };
    }

    private static uint CombineUInt32(ushort w0, ushort w1, bool wordSwap) =>
        wordSwap
            ? ((uint)w1 << 16) | w0
            : ((uint)w0 << 16) | w1;

    private static double DecodeFloat64(ReadOnlySpan<ushort> words, bool wordSwap)
    {
        ulong bits = wordSwap
            ? ((ulong)words[3] << 48) | ((ulong)words[2] << 32) | ((ulong)words[1] << 16) | words[0]
            : ((ulong)words[0] << 48) | ((ulong)words[1] << 32) | ((ulong)words[2] << 16) | words[3];
        return BitConverter.UInt64BitsToDouble(bits);
    }
}

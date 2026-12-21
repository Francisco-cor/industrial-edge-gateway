using System.Globalization;
using G3.Core.Models;
using G3.Drivers.Modbus;
using Xunit;

namespace G3.Tests;

public sealed class RegisterBatchPlannerTests
{
    private static TagDefinition MakeTag(ushort address, TagDataType type = TagDataType.UInt16, ModbusRegisterArea area = ModbusRegisterArea.HoldingRegister) =>
        new()
        {
            Path = $"acme/laguna/moldeo/linea1/iny01/reg_{address}",
            Source = "plc-modbus",
            Address = address.ToString(CultureInfo.InvariantCulture),
            DataType = type,
            ModbusArea = area
        };

    [Fact]
    public void GroupsContiguousAndSmallGapRegistersIntoMinimalBatches()
    {
        var tags = new[]
        {
            MakeTag(10),
            MakeTag(11),
            MakeTag(14), // gap of 2 <= 8 -> same batch
            MakeTag(100), // gap > 8 -> new batch
            MakeTag(101),
            MakeTag(10, area: ModbusRegisterArea.InputRegister) // separate area
        };

        var batches = RegisterBatchPlanner.Plan(tags, maxBatchRegisters: 120, maxBatchGap: 8);

        Assert.Equal(3, batches.Count);

        var holdingBatches = batches.Where(b => b.Area == ModbusRegisterArea.HoldingRegister).OrderBy(b => b.StartAddress).ToList();
        Assert.Equal(2, holdingBatches.Count);
        Assert.Equal((ushort)10, holdingBatches[0].StartAddress);
        Assert.Equal((ushort)5, holdingBatches[0].RegisterCount); // 10..14 inclusive
        Assert.Equal(3, holdingBatches[0].Tags.Count);

        Assert.Equal((ushort)100, holdingBatches[1].StartAddress);
        Assert.Equal((ushort)2, holdingBatches[1].RegisterCount);
    }

    [Fact]
    public void SplitsBatchesExceedingMaxBatchRegisters()
    {
        var tags = Enumerable.Range(0, 250).Select(i => MakeTag((ushort)i)).ToList();
        var batches = RegisterBatchPlanner.Plan(tags, maxBatchRegisters: 120, maxBatchGap: 0);

        Assert.Equal(3, batches.Count);
        Assert.Equal((ushort)120, batches[0].RegisterCount);
        Assert.Equal((ushort)120, batches[1].RegisterCount);
        Assert.Equal((ushort)10, batches[2].RegisterCount);
    }

    [Fact]
    public void DecodesInt16Float32AndWordSwappedValues()
    {
        var floatVal = 123.45f;
        var bits = BitConverter.SingleToUInt32Bits(floatVal);
        var hi = (ushort)(bits >> 16);
        var lo = (ushort)(bits & 0xFFFF);

        var bigEndianTag = MakeTag(0, TagDataType.Float32);
        var decoded = (float)RegisterBatchPlanner.DecodeValue([hi, lo], 0, bigEndianTag);
        Assert.Equal(floatVal, decoded, precision: 4);

        var swappedTag = MakeTag(0, TagDataType.Float32) with { WordSwap = true };
        var decodedSwapped = (float)RegisterBatchPlanner.DecodeValue([lo, hi], 0, swappedTag);
        Assert.Equal(floatVal, decodedSwapped, precision: 4);
    }
}

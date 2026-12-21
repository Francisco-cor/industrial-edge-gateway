using System.Globalization;
using G3.Core.Models;
using G3.Core.Pipeline;
using Xunit;

namespace G3.Tests;

public sealed class SampleProcessorTests
{
    private static TagDefinition CreateTempTag(double deadband = 0.2) =>
        new()
        {
            Path = "acme/laguna/moldeo/linea1/iny02/bomba/temperatura_c",
            Source = "plc-modbus",
            Address = "11",
            DataType = TagDataType.UInt16,
            Scale = new ScaleConfig { RawMin = 0, RawMax = 10000, EngMin = 0, EngMax = 150 },
            Unit = "C",
            Deadband = deadband,
            G1AssetCode = "ASSET-INY-02-PUMP"
        };

    [Fact]
    public void AppliesLinearScalingAndPreservesTimestampsAndMetadata()
    {
        var tag = CreateTempTag(deadband: 0);
        var processor = new SampleProcessor([tag]);
        var srcTs = new DateTimeOffset(2026, 12, 21, 12, 0, 0, TimeSpan.Zero);
        var srvTs = srcTs.AddMilliseconds(35);

        var processed = processor.Process(new Sample
        {
            TagPath = tag.Path,
            Value = (ushort)5000,
            Quality = SampleQuality.Good,
            SourceTimestamp = srcTs,
            ServerTimestamp = srvTs
        });

        Assert.NotNull(processed);
        Assert.Equal(75.0, Convert.ToDouble(processed.Value, CultureInfo.InvariantCulture), precision: 4);
        Assert.Equal(SampleQuality.Good, processed.Quality);
        Assert.Equal(srcTs, processed.SourceTimestamp);
        Assert.Equal(srvTs, processed.ServerTimestamp);
        Assert.Equal(1, processed.Seq);
        Assert.Equal("C", processed.Unit);
        Assert.Equal("ASSET-INY-02-PUMP", processed.G1AssetCode);
    }

    [Fact]
    public void DeadbandSuppressesSmallNoiseButEmitsLargeChangesAndQualityTransitions()
    {
        var tag = CreateTempTag(deadband: 1.0);
        var processor = new SampleProcessor([tag]);
        var now = DateTimeOffset.UtcNow;

        // First sample: raw 4000 -> 60.0 C (always emitted)
        var s1 = processor.Process(new Sample
        {
            TagPath = tag.Path,
            Value = 4000,
            Quality = SampleQuality.Good,
            SourceTimestamp = now,
            ServerTimestamp = now
        });
        Assert.NotNull(s1);
        Assert.Equal(1, s1.Seq);

        // Small noise: raw 4030 -> 60.45 C (delta 0.45 < deadband 1.0 -> suppressed)
        var s2 = processor.Process(new Sample
        {
            TagPath = tag.Path,
            Value = 4030,
            Quality = SampleQuality.Good,
            SourceTimestamp = now.AddSeconds(1),
            ServerTimestamp = now.AddSeconds(1)
        });
        Assert.Null(s2);

        // Larger delta: raw 4100 -> 61.5 C (delta 1.5 >= deadband 1.0 -> emitted)
        var s3 = processor.Process(new Sample
        {
            TagPath = tag.Path,
            Value = 4100,
            Quality = SampleQuality.Good,
            SourceTimestamp = now.AddSeconds(2),
            ServerTimestamp = now.AddSeconds(2)
        });
        Assert.NotNull(s3);
        Assert.Equal(2, s3.Seq);

        // Quality drop Good -> Bad MUST always be emitted regardless of deadband
        var s4 = processor.Process(new Sample
        {
            TagPath = tag.Path,
            Value = null,
            Quality = SampleQuality.Bad,
            SourceTimestamp = now.AddSeconds(3),
            ServerTimestamp = now.AddSeconds(3)
        });
        Assert.NotNull(s4);
        Assert.Equal(SampleQuality.Bad, s4.Quality);
        Assert.Equal(3, s4.Seq);
    }

    [Fact]
    public void HotReloadUpdatePreservesSequenceNumbers()
    {
        var tag = CreateTempTag(deadband: 0);
        var processor = new SampleProcessor([tag]);
        var now = DateTimeOffset.UtcNow;

        var first = processor.Process(new Sample
        {
            TagPath = tag.Path,
            Value = 2000,
            Quality = SampleQuality.Good,
            SourceTimestamp = now,
            ServerTimestamp = now
        });
        Assert.Equal(1, first!.Seq);

        processor.UpdateTags([tag with { Deadband = 0.05 }]);

        var second = processor.Process(new Sample
        {
            TagPath = tag.Path,
            Value = 3000,
            Quality = SampleQuality.Good,
            SourceTimestamp = now.AddSeconds(1),
            ServerTimestamp = now.AddSeconds(1)
        });
        Assert.Equal(2, second!.Seq);
    }
}

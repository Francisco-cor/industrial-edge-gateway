using System.Buffers;
using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using G3.Core.Configuration;
using G3.Core.Models;
using G3.Sparkplug;
using G3.Sparkplug.Proto;
using Microsoft.Extensions.Logging.Abstractions;
using MQTTnet;
using MQTTnet.Protocol;
using MQTTnet.Server;
using Xunit;

namespace G3.Tests;

public sealed class SparkplugConformanceTests
{
    private static List<TagDefinition> SampleTags() =>
    [
        new TagDefinition
        {
            Path = "acme/laguna/moldeo/linea1/iny01/motor/vibracion_rms",
            Source = "plc-opcua",
            Address = "ns=2;s=iny01.motor.vibration_rms",
            DataType = TagDataType.Float64,
            Unit = "mm/s",
            G1AssetCode = "ASSET-INY-01-MOT",
            Priority = SamplePriority.Alarm
        },
        new TagDefinition
        {
            Path = "acme/laguna/moldeo/linea1/iny02/bomba/temperatura_c",
            Source = "plc-modbus",
            Address = "11",
            DataType = TagDataType.UInt16,
            Scale = new ScaleConfig { RawMin = 0, RawMax = 10000, EngMin = 0, EngMax = 150 },
            Unit = "C",
            G1AssetCode = "ASSET-INY-02-PUMP"
        }
    ];

    [Fact]
    public void MapsIsa95HierarchyToSparkplugTopicsDeterministically()
    {
        var addr = Isa95NamespaceMapper.Parse("acme/laguna/moldeo/linea1/iny01/motor/vibracion_rms");

        Assert.Equal("acme.laguna.moldeo", addr.GroupId);
        Assert.Equal("linea1", addr.EdgeNodeId);
        Assert.Equal("iny01", addr.DeviceId);
        Assert.Equal("motor/vibracion_rms", addr.MetricName);
        Assert.Equal("spBv1.0/acme.laguna.moldeo/NBIRTH/linea1", Isa95NamespaceMapper.NodeBirthTopic(addr.GroupId, addr.EdgeNodeId));
        Assert.Equal("spBv1.0/acme.laguna.moldeo/DBIRTH/linea1/iny01", Isa95NamespaceMapper.DeviceBirthTopic(addr.GroupId, addr.EdgeNodeId, addr.DeviceId));
        Assert.Equal("spBv1.0/acme.laguna.moldeo/DDATA/linea1/iny01", Isa95NamespaceMapper.DeviceDataTopic(addr.GroupId, addr.EdgeNodeId, addr.DeviceId));
        Assert.Equal("spBv1.0/acme.laguna.moldeo/NDEATH/linea1", Isa95NamespaceMapper.NodeDeathTopic(addr.GroupId, addr.EdgeNodeId));
    }

    [Fact]
    public async Task EnforcesBirthBeforeDataThirdPartyDiscoveryRebirthAndDeathOnCut()
    {
        var mqttPort = ReserveFreeTcpPort();
        using var mqttServer = new MqttServerFactory().CreateMqttServer(
            new MqttServerOptionsBuilder()
                .WithDefaultEndpoint()
                .WithDefaultEndpointPort(mqttPort)
                .Build());
        await mqttServer.StartAsync();

        await using var proxy = new TcpFaultProxy("127.0.0.1", mqttPort);
        await proxy.StartAsync();

        try
        {
            // Independent third-party Sparkplug subscriber (e.g. Ignition Maker / MQTT Explorer)
            // Discovers metrics ONLY by observing NBIRTH/DBIRTH certificates on spBv1.0/#
            using var thirdPartyHost = new MqttClientFactory().CreateMqttClient();
            var received = new ConcurrentQueue<(string Topic, Payload Payload)>();
            var discoveredByAlias = new ConcurrentDictionary<(string Device, ulong Alias), string>();

            thirdPartyHost.ApplicationMessageReceivedAsync += e =>
            {
                var topic = e.ApplicationMessage.Topic;
                if (topic.StartsWith("spBv1.0/acme.laguna.moldeo/", StringComparison.Ordinal))
                {
                    var payload = SparkplugPayloadCodec.Decode(e.ApplicationMessage.Payload.ToArray());
                    received.Enqueue((topic, payload));

                    if (topic.Contains("/DBIRTH/", StringComparison.Ordinal))
                    {
                        var device = topic.Split('/')[^1];
                        foreach (var m in payload.Metrics)
                        {
                            discoveredByAlias[(device, m.Alias)] = m.Name;
                        }
                    }
                }

                return Task.CompletedTask;
            };

            await thirdPartyHost.ConnectAsync(new MqttClientOptionsBuilder()
                .WithTcpServer("127.0.0.1", mqttPort)
                .WithClientId("third-party-scada")
                .Build());
            await thirdPartyHost.SubscribeAsync("spBv1.0/#");

            var tags = SampleTags();
            var mqttCfg = new MqttConfig
            {
                Host = "127.0.0.1",
                Port = proxy.ListenPort,
                ClientId = "g3-spb-node-1",
                Protocol = "sparkplugb",
                QualityOfService = 1
            };

            await using var node = new SparkplugEdgeNodePublisher(
                mqttCfg,
                new SparkplugConfig { UseAliases = true },
                tags,
                NullLogger<SparkplugEdgeNodePublisher>.Instance);

            // 1. Birth-before-data invariant: publishing before Connect/Birth MUST throw
            var now = DateTimeOffset.UtcNow;
            await Assert.ThrowsAsync<InvalidOperationException>(() =>
                node.PublishAsync(new Sample
                {
                    TagPath = tags[0].Path,
                    Value = 3.5,
                    Quality = SampleQuality.Good,
                    SourceTimestamp = now,
                    ServerTimestamp = now,
                    Seq = 1
                }, CancellationToken.None));

            // 2. Connect -> NBIRTH (seq=0) + 2 DBIRTHs (iny01, iny02)
            await node.ConnectAsync(CancellationToken.None);
            await WaitUntilAsync(() => received.Count >= 3, TimeSpan.FromSeconds(5));

            var birthMessages = received.ToArray();
            Assert.Equal("spBv1.0/acme.laguna.moldeo/NBIRTH/linea1", birthMessages[0].Topic);
            Assert.Equal(0UL, birthMessages[0].Payload.Seq);
            Assert.Contains(birthMessages[0].Payload.Metrics, m => m.Name == "bdSeq" && m.LongValue == 0);
            Assert.Contains(birthMessages[0].Payload.Metrics, m => m.Name == "Node Control/Rebirth" && !m.BooleanValue);

            // Third-party host discovered both devices & metrics solely from DBIRTH!
            Assert.Equal(2, discoveredByAlias.Count);
            Assert.Contains("motor/vibracion_rms", discoveredByAlias.Values);
            Assert.Contains("bomba/temperatura_c", discoveredByAlias.Values);

            // 3. Publish DDATA -> resolved via alias discovered from DBIRTH
            await node.PublishAsync(new Sample
            {
                TagPath = tags[0].Path,
                Value = 4.25,
                Quality = SampleQuality.Good,
                SourceTimestamp = now,
                ServerTimestamp = now.AddMilliseconds(5),
                Seq = 1,
                Unit = "mm/s",
                G1AssetCode = "ASSET-INY-01-MOT"
            }, CancellationToken.None);

            await WaitUntilAsync(() => received.Any(r => r.Topic.EndsWith("/DDATA/linea1/iny01", StringComparison.Ordinal)), TimeSpan.FromSeconds(5));
            var ddata = received.First(r => r.Topic.EndsWith("/DDATA/linea1/iny01", StringComparison.Ordinal));
            var metric = Assert.Single(ddata.Payload.Metrics);
            Assert.Equal("motor/vibracion_rms", discoveredByAlias[("iny01", metric.Alias)]);
            Assert.Equal(4.25, metric.DoubleValue, precision: 3);
            Assert.False(metric.IsHistorical);

            // 4. Send NCMD Rebirth -> node must republish NBIRTH (seq=0) + DBIRTHs
            var countBeforeRebirth = received.Count;
            var ncmdPayload = SparkplugPayloadCodec.EncodeRebirthCommand(DateTimeOffset.UtcNow);
            await thirdPartyHost.PublishAsync(new MqttApplicationMessageBuilder()
                .WithTopic("spBv1.0/acme.laguna.moldeo/NCMD/linea1")
                .WithPayload(ncmdPayload)
                .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce)
                .Build());

            await WaitUntilAsync(() => received.Count >= countBeforeRebirth + 3, TimeSpan.FromSeconds(5));
            var afterRebirth = received.Skip(countBeforeRebirth).ToList();
            Assert.Contains(afterRebirth, m => m.Topic.EndsWith("/NBIRTH/linea1", StringComparison.Ordinal) && m.Payload.Seq == 0);
            Assert.Equal(1, node.RebirthCount);

            // 5. Hard TCP cut -> Broker MUST publish NDEATH (Last Will) with matching bdSeq=0!
            proxy.SetOffline(true);
            await WaitUntilAsync(() => received.Any(r => r.Topic.EndsWith("/NDEATH/linea1", StringComparison.Ordinal)), TimeSpan.FromSeconds(10));
            var ndeath = received.First(r => r.Topic.EndsWith("/NDEATH/linea1", StringComparison.Ordinal));
            Assert.Contains(ndeath.Payload.Metrics, m => m.Name == "bdSeq" && m.LongValue == 0);

            await thirdPartyHost.DisconnectAsync();
        }
        finally
        {
            await mqttServer.StopAsync();
        }
    }

    [Fact]
    public async Task PrimaryHostStateGatesBirthAndPublishing()
    {
        var mqttPort = ReserveFreeTcpPort();
        using var mqttServer = new MqttServerFactory().CreateMqttServer(
            new MqttServerOptionsBuilder()
                .WithDefaultEndpoint()
                .WithDefaultEndpointPort(mqttPort)
                .Build());
        await mqttServer.StartAsync();

        try
        {
            using var primaryHost = new MqttClientFactory().CreateMqttClient();
            var birthCount = 0;
            primaryHost.ApplicationMessageReceivedAsync += e =>
            {
                if (e.ApplicationMessage.Topic.Contains("/NBIRTH/", StringComparison.Ordinal))
                {
                    Interlocked.Increment(ref birthCount);
                }

                return Task.CompletedTask;
            };

            await primaryHost.ConnectAsync(new MqttClientOptionsBuilder()
                .WithTcpServer("127.0.0.1", mqttPort)
                .WithClientId("scada-primary")
                .Build());
            await primaryHost.SubscribeAsync("spBv1.0/#");

            var tags = SampleTags();
            await using var node = new SparkplugEdgeNodePublisher(
                new MqttConfig { Host = "127.0.0.1", Port = mqttPort, ClientId = "g3-node-state-test", Protocol = "sparkplugb" },
                new SparkplugConfig { PrimaryHostId = "scada-primary" },
                tags,
                NullLogger<SparkplugEdgeNodePublisher>.Instance);

            // Connect while primary host has NOT announced ONLINE yet
            await node.ConnectAsync(CancellationToken.None);
            await Task.Delay(250);
            Assert.Equal(EdgeNodeLifecycleState.ConnectedWaitingPrimaryHost, node.LifecycleState);
            Assert.False(node.IsReadyToPublish);
            Assert.Equal(0, Volatile.Read(ref birthCount));

            // Primary host announces ONLINE (Sparkplug 3.0 JSON)
            await primaryHost.PublishAsync(new MqttApplicationMessageBuilder()
                .WithTopic("spBv1.0/STATE/scada-primary")
                .WithPayload(SparkplugPayloadCodec.EncodePrimaryHostStateV3(true, DateTimeOffset.UtcNow))
                .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce)
                .Build());

            await WaitUntilAsync(() => node.IsReadyToPublish && Volatile.Read(ref birthCount) == 1, TimeSpan.FromSeconds(5));
            Assert.Equal(EdgeNodeLifecycleState.BirthPublished, node.LifecycleState);

            // Primary host goes OFFLINE -> node must pause publishing
            await primaryHost.PublishAsync(new MqttApplicationMessageBuilder()
                .WithTopic("spBv1.0/STATE/scada-primary")
                .WithPayload(SparkplugPayloadCodec.EncodePrimaryHostStateV3(false, DateTimeOffset.UtcNow))
                .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce)
                .Build());

            await WaitUntilAsync(() => !node.IsReadyToPublish, TimeSpan.FromSeconds(5));
            Assert.Equal(EdgeNodeLifecycleState.ConnectedWaitingPrimaryHost, node.LifecycleState);

            await primaryHost.DisconnectAsync();
        }
        finally
        {
            await mqttServer.StopAsync();
        }
    }

    private static async Task WaitUntilAsync(Func<bool> condition, TimeSpan timeout)
    {
        var deadline = DateTimeOffset.UtcNow + timeout;
        while (DateTimeOffset.UtcNow < deadline)
        {
            if (condition())
            {
                return;
            }

            await Task.Delay(25);
        }

        Assert.True(condition(), $"Condition was not met within {timeout.TotalSeconds:F1}s.");
    }

    private static int ReserveFreeTcpPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }
}

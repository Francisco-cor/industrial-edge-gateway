using System.Text.Json.Serialization;

namespace G3.Core.Models;

[JsonConverter(typeof(JsonStringEnumConverter))]
public enum SampleQuality
{
    Good = 0,
    Uncertain = 1,
    Bad = 2
}

[JsonConverter(typeof(JsonStringEnumConverter))]
public enum TagDataType
{
    Float64,
    Float32,
    Int16,
    UInt16,
    Int32,
    UInt32,
    Boolean,
    String
}

[JsonConverter(typeof(JsonStringEnumConverter))]
public enum ModbusRegisterArea
{
    HoldingRegister = 3,
    InputRegister = 4
}

[JsonConverter(typeof(JsonStringEnumConverter))]
public enum SamplePriority
{
    Low = 0,
    Normal = 1,
    Alarm = 2
}

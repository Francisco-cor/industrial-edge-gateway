using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using G3.Core.Models;
using Json.Schema;
using YamlDotNet.Core;
using YamlDotNet.RepresentationModel;

namespace G3.Core.Configuration;

public sealed record ConfigLoadResult(GatewayConfig? Config, IReadOnlyList<string> Errors)
{
    public bool IsValid => Config is not null && Errors.Count == 0;
}

public sealed partial class GatewayConfigLoader
{
    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        PropertyNameCaseInsensitive = true
    };

    private readonly JsonSchema _schema;

    public GatewayConfigLoader(string schemaJson)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(schemaJson);
        _schema = JsonSchema.FromText(schemaJson);
    }

    public static GatewayConfigLoader FromSchemaFile(string schemaPath)
    {
        var schemaText = File.ReadAllText(schemaPath);
        return new GatewayConfigLoader(schemaText);
    }

    public ConfigLoadResult LoadFromFile(string yamlPath)
    {
        if (!File.Exists(yamlPath))
        {
            return new ConfigLoadResult(null, [$"Configuration file not found: {yamlPath}"]);
        }

        var yamlText = File.ReadAllText(yamlPath);
        return LoadFromYaml(yamlText);
    }

    public ConfigLoadResult LoadFromYaml(string yamlText)
    {
        if (string.IsNullOrWhiteSpace(yamlText))
        {
            return new ConfigLoadResult(null, ["YAML configuration is empty."]);
        }

        var yamlStream = new YamlStream();
        try
        {
            using var reader = new StringReader(yamlText);
            yamlStream.Load(reader);
        }
        catch (YamlException ex)
        {
            return new ConfigLoadResult(null, [$"Invalid YAML syntax: {ex.Message}"]);
        }

        if (yamlStream.Documents.Count == 0 || yamlStream.Documents[0].RootNode is null)
        {
            return new ConfigLoadResult(null, ["YAML document is empty."]);
        }

        var jsonNode = ConvertYamlNodeToJsonNode(yamlStream.Documents[0].RootNode);
        var evaluation = _schema.Evaluate(jsonNode, new EvaluationOptions
        {
            OutputFormat = OutputFormat.List
        });

        var errors = new List<string>();
        if (!evaluation.IsValid)
        {
            CollectSchemaErrors(evaluation, errors);
            return new ConfigLoadResult(null, errors);
        }

        GatewayConfig? config;
        try
        {
            config = jsonNode.Deserialize<GatewayConfig>(JsonOptions);
        }
        catch (JsonException ex)
        {
            return new ConfigLoadResult(null, [$"Failed to bind configuration model: {ex.Message}"]);
        }

        if (config is null)
        {
            return new ConfigLoadResult(null, ["Configuration model binding produced null."]);
        }

        ValidateSemantics(config, errors);
        return errors.Count == 0
            ? new ConfigLoadResult(config, [])
            : new ConfigLoadResult(null, errors);
    }

    private static void CollectSchemaErrors(EvaluationResults results, List<string> errors)
    {
        if (results.Errors is not null)
        {
            foreach (var (keyword, message) in results.Errors)
            {
                errors.Add($"Schema [{results.InstanceLocation}] ({keyword}): {message}");
            }
        }

        if (results.Details is not null)
        {
            foreach (var detail in results.Details)
            {
                if (!detail.IsValid)
                {
                    CollectSchemaErrors(detail, errors);
                }
            }
        }
    }

    private static void ValidateSemantics(GatewayConfig config, List<string> errors)
    {
        var sourceNames = new HashSet<string>(StringComparer.Ordinal);
        foreach (var source in config.Sources)
        {
            if (!sourceNames.Add(source.Name))
            {
                errors.Add($"Duplicate source name '{source.Name}'.");
            }

            if (string.Equals(source.Type, "opcua", StringComparison.OrdinalIgnoreCase))
            {
                if (string.IsNullOrWhiteSpace(source.Endpoint))
                {
                    errors.Add($"OPC UA source '{source.Name}' requires 'endpoint'.");
                }
            }
            else if (string.Equals(source.Type, "modbus", StringComparison.OrdinalIgnoreCase))
            {
                if (string.IsNullOrWhiteSpace(source.Host))
                {
                    errors.Add($"Modbus source '{source.Name}' requires 'host'.");
                }

                if (source.Port is < 1 or > 65535)
                {
                    errors.Add($"Modbus source '{source.Name}' has invalid port {source.Port}.");
                }

                if (source.MaxBatchRegisters is < 1 or > 125)
                {
                    errors.Add($"Modbus source '{source.Name}' maxBatchRegisters must be between 1 and 125.");
                }
            }
            else
            {
                errors.Add($"Source '{source.Name}' has unsupported type '{source.Type}'.");
            }
        }

        var tagPaths = new HashSet<string>(StringComparer.Ordinal);
        foreach (var tag in config.Tags)
        {
            if (!tagPaths.Add(tag.Path))
            {
                errors.Add($"Duplicate tag path '{tag.Path}'.");
            }

            if (!Isa95PathRegex().IsMatch(tag.Path))
            {
                errors.Add($"Tag path '{tag.Path}' must follow ISA-95 slash-delimited format (at least 5 segments: enterprise/site/area/line/cell/...).");
            }

            if (!sourceNames.Contains(tag.Source))
            {
                errors.Add($"Tag '{tag.Path}' references unknown source '{tag.Source}'.");
            }

            if (tag.Scale is not null && Math.Abs(tag.Scale.RawMax - tag.Scale.RawMin) < double.Epsilon)
            {
                errors.Add($"Tag '{tag.Path}' scale has RawMin == RawMax ({tag.Scale.RawMin}).");
            }

            if (tag.Deadband < 0)
            {
                errors.Add($"Tag '{tag.Path}' deadband must be >= 0.");
            }
        }
    }

    private static JsonNode? ConvertYamlNodeToJsonNode(YamlNode node)
    {
        switch (node)
        {
            case YamlMappingNode mapping:
                var obj = new JsonObject();
                foreach (var (keyNode, valueNode) in mapping.Children)
                {
                    var key = ((YamlScalarNode)keyNode).Value ?? string.Empty;
                    obj[key] = ConvertYamlNodeToJsonNode(valueNode);
                }

                return obj;

            case YamlSequenceNode sequence:
                var arr = new JsonArray();
                foreach (var child in sequence.Children)
                {
                    arr.Add(ConvertYamlNodeToJsonNode(child));
                }

                return arr;

            case YamlScalarNode scalar:
                return ConvertYamlScalarToJsonNode(scalar);

            default:
                return null;
        }
    }

    private static JsonValue? ConvertYamlScalarToJsonNode(YamlScalarNode scalar)
    {
        if (scalar.Value is null)
        {
            return null;
        }

        // Preserve explicit YAML quoting as JSON strings (e.g. address: "10").
        if (scalar.Style is ScalarStyle.SingleQuoted or ScalarStyle.DoubleQuoted or ScalarStyle.Literal or ScalarStyle.Folded)
        {
            return JsonValue.Create(scalar.Value);
        }

        var raw = scalar.Value;
        if (raw is "null" or "Null" or "NULL" or "~")
        {
            return null;
        }

        if (raw is "true" or "True" or "TRUE")
        {
            return JsonValue.Create(true);
        }

        if (raw is "false" or "False" or "FALSE")
        {
            return JsonValue.Create(false);
        }

        if (long.TryParse(raw, NumberStyles.Integer, CultureInfo.InvariantCulture, out var intVal))
        {
            return JsonValue.Create(intVal);
        }

        if (double.TryParse(raw, NumberStyles.Float, CultureInfo.InvariantCulture, out var dblVal) &&
            !double.IsNaN(dblVal) && !double.IsInfinity(dblVal))
        {
            return JsonValue.Create(dblVal);
        }

        return JsonValue.Create(raw);
    }

    [GeneratedRegex(@"^[a-z0-9_-]+(/[a-z0-9_-]+){4,}$", RegexOptions.CultureInvariant)]
    private static partial Regex Isa95PathRegex();
}

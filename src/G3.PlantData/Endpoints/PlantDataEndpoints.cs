using System.Globalization;
using G3.Historian.Oee;
using G3.Historian.Storage;
using G3.PlantData.Services;

namespace G3.PlantData.Endpoints;

public sealed record TagSamplesResponse(
    string TagPath,
    DateTimeOffset FromUtc,
    DateTimeOffset ToUtc,
    AggregateFunction Agg,
    string Bucket,
    IReadOnlyList<AggregatedSampleBucket> Samples);

public static class PlantDataEndpoints
{
    public static void MapPlantDataEndpoints(this WebApplication app)
    {
        app.MapGet("/health", () => Results.Ok(new { status = "ok", service = "g3-plant-data" }))
            .WithName("GetHealth")
            .WithTags("Health");

        app.MapGet("/v1/oee", async (
            string line,
            DateTimeOffset from,
            DateTimeOffset to,
            string? granularity,
            OeeQueryService service,
            CancellationToken ct) =>
        {
            if (string.IsNullOrWhiteSpace(line) || to <= from)
            {
                return Results.BadRequest(new { error = "Required query parameters: line, from, to (to > from)." });
            }

            if (!TryParseGranularity(granularity, out var parsedGranularity))
            {
                return Results.BadRequest(new { error = "granularity must be 'shift' or 'hour'." });
            }

            var result = await service.GetLineOeeAsync(line, from.ToUniversalTime(), to.ToUniversalTime(), parsedGranularity, ct);
            return result is null
                ? Results.NotFound(new { error = $"Line '{line}' not found." })
                : Results.Ok(result);
        })
        .WithName("GetLineOee")
        .WithTags("OEE");

        app.MapGet("/v1/machines/{id}/states", async (
            string id,
            DateTimeOffset from,
            DateTimeOffset to,
            OeeQueryService service,
            CancellationToken ct) =>
        {
            if (to <= from)
            {
                return Results.BadRequest(new { error = "'to' must be strictly greater than 'from'." });
            }

            var result = await service.GetMachineStatesAsync(id, from.ToUniversalTime(), to.ToUniversalTime(), ct);
            return result is null
                ? Results.NotFound(new { error = $"Machine '{id}' not found." })
                : Results.Ok(result);
        })
        .WithName("GetMachineStates")
        .WithTags("Machines");

        app.MapGet("/v1/losses", async (
            string line,
            DateTimeOffset from,
            DateTimeOffset to,
            OeeQueryService service,
            CancellationToken ct) =>
        {
            if (string.IsNullOrWhiteSpace(line) || to <= from)
            {
                return Results.BadRequest(new { error = "Required query parameters: line, from, to (to > from)." });
            }

            var result = await service.GetLineLossesAsync(line, from.ToUniversalTime(), to.ToUniversalTime(), ct);
            return result is null
                ? Results.NotFound(new { error = $"Line '{line}' not found." })
                : Results.Ok(result);
        })
        .WithName("GetLineLosses")
        .WithTags("OEE");

        // Supports BOTH URL-encoded paths (/v1/tags/acme%2Flaguna%2F.../samples)
        // AND unencoded slash-delimited ISA-95 paths (/v1/tags/acme/laguna/.../samples).
        app.MapGet("/v1/tags/{**rest}", async (
            string rest,
            DateTimeOffset from,
            DateTimeOffset to,
            string? agg,
            string? bucket,
            IHistorianRepository historian,
            CancellationToken ct) =>
        {
            const string suffix = "/samples";
            if (!rest.EndsWith(suffix, StringComparison.OrdinalIgnoreCase) || rest.Length <= suffix.Length)
            {
                return Results.NotFound(new { error = "Expected route format: /v1/tags/{path}/samples" });
            }

            if (to <= from)
            {
                return Results.BadRequest(new { error = "'to' must be strictly greater than 'from'." });
            }

            var tagPath = Uri.UnescapeDataString(rest[..^suffix.Length]).Trim('/');
            if (!TryParseAggregate(agg, out var parsedAgg))
            {
                return Results.BadRequest(new { error = "agg must be one of: avg, min, max, last." });
            }

            var bucketText = string.IsNullOrWhiteSpace(bucket) ? "1m" : bucket.Trim();
            if (!TryParseBucket(bucketText, out var parsedBucket))
            {
                return Results.BadRequest(new { error = "bucket must be a duration such as '10s', '1m', '5m', or '1h'." });
            }

            var samples = await historian.QueryAggregatedSamplesAsync(
                tagPath,
                from.ToUniversalTime(),
                to.ToUniversalTime(),
                parsedAgg,
                parsedBucket,
                ct);

            return Results.Ok(new TagSamplesResponse(
                tagPath,
                from.ToUniversalTime(),
                to.ToUniversalTime(),
                parsedAgg,
                bucketText,
                samples));
        })
        .WithName("GetTagSamples")
        .WithTags("Historian");
    }

    public static bool TryParseGranularity(string? value, out OeeGranularity granularity)
    {
        if (string.IsNullOrWhiteSpace(value))
        {
            granularity = OeeGranularity.Shift;
            return true;
        }

        return Enum.TryParse(value, ignoreCase: true, out granularity);
    }

    public static bool TryParseAggregate(string? value, out AggregateFunction agg)
    {
        if (string.IsNullOrWhiteSpace(value))
        {
            agg = AggregateFunction.Avg;
            return true;
        }

        return Enum.TryParse(value, ignoreCase: true, out agg);
    }

    public static bool TryParseBucket(string value, out TimeSpan bucket)
    {
        bucket = default;
        if (value.Length < 2)
        {
            return false;
        }

        var unit = char.ToLowerInvariant(value[^1]);
        if (!int.TryParse(value[..^1], NumberStyles.Integer, CultureInfo.InvariantCulture, out var amount) || amount <= 0)
        {
            return false;
        }

        bucket = unit switch
        {
            's' => TimeSpan.FromSeconds(amount),
            'm' => TimeSpan.FromMinutes(amount),
            'h' => TimeSpan.FromHours(amount),
            'd' => TimeSpan.FromDays(amount),
            _ => default
        };

        return bucket > TimeSpan.Zero;
    }
}

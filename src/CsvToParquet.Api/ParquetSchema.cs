using System.Text.Json;
using Microsoft.OpenApi;

namespace CsvToParquet.Api;

internal static class ParquetSchema
{
    internal const string Header = "X-Parquet-Schema";
    internal const int MaxHeaderLength = 8192;

    internal static IList<IOpenApiParameter> DescribeRequestHeader(OpenApiOperation operation)
    {
        operation.Parameters ??= [];
        operation.Parameters.Add(new OpenApiParameter
        {
            Name = Header,
            In = ParameterLocation.Header,
            Description = """Map column names to DuckDB types, for example {"id":"BIGINT","amount":"DECIMAL(28,6)"}. The output uses the declared column order.""",
            Schema = new OpenApiSchema { Type = JsonSchemaType.String }
        });
        return operation.Parameters;
    }

    internal static bool TryRead(HttpRequest request, out Dictionary<string, string>? schema)
    {
        schema = null;
        if (!request.Headers.TryGetValue(Header, out var header)) return true;
        try
        {
            schema = ParseSchema(header.ToString());
            return true;
        }
        catch (JsonException)
        {
            return false;
        }
    }

    internal static IResult InvalidHeader() => Results.Problem(statusCode: 400, title: "Invalid X-Parquet-Schema",
        detail: "Send a JSON object mapping column names to DuckDB type names.");

    private static Dictionary<string, string> ParseSchema(string header)
    {
        if (header.Length is 0 or > MaxHeaderLength)
        {
            throw new JsonException();
        }

        using var document = JsonDocument.Parse(header);
        if (document.RootElement.ValueKind != JsonValueKind.Object)
        {
            throw new JsonException();
        }

        var schema = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var column in document.RootElement.EnumerateObject())
        {
            if (column.Name.Length is 0 or > 256 || column.Name.Contains('\0') ||
                column.Value.ValueKind != JsonValueKind.String || schema.Count >= 256 ||
                column.Value.GetString() is not { Length: > 0 and <= 4096 } type ||
                type.Contains('\0') || !schema.TryAdd(column.Name, type))
            {
                throw new JsonException();
            }
        }

        return schema.Count == 0 ? throw new JsonException() : schema;
    }
}

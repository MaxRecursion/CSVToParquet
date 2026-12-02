using System.Net;
using System.Net.Http.Headers;
using System.Text;

namespace CsvToParquet.Api.Tests;

/// <summary>A Blazor WebAssembly client on another origin must be able to call the routes and read the X-Parquet-* headers.</summary>
public sealed class CorsTests
{
    private const string Origin = "https://blazor.example";
    private const string Route = "/api/convert/csv-to-zstd-parquet";

    [Fact]
    public async Task ConfiguredOrigin_GetsPreflightAndExposedHeaders()
    {
        await using var app = new TestApp { HostSettings = { ["Cors:AllowedOrigins:0"] = Origin } };
        using var client = app.CreateClient();

        using var preflight = new HttpRequestMessage(HttpMethod.Options, Route);
        preflight.Headers.Add("Origin", Origin);
        preflight.Headers.Add("Access-Control-Request-Method", "POST");
        preflight.Headers.Add("Access-Control-Request-Headers", "content-type,x-parquet-schema");
        using var allowed = await client.SendAsync(preflight);
        Assert.Equal(HttpStatusCode.NoContent, allowed.StatusCode);
        Assert.Equal(Origin, allowed.Headers.GetValues("Access-Control-Allow-Origin").Single());

        using var post = new HttpRequestMessage(HttpMethod.Post, Route) { Content = new StringContent("id\n1\n", Encoding.UTF8, "text/csv") };
        post.Headers.Add("Origin", Origin);
        using var response = await client.SendAsync(post);
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        var exposed = string.Join(",", response.Headers.GetValues("Access-Control-Expose-Headers"));
        Assert.Contains("X-Parquet-Schema", exposed, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("X-Parquet-Rows", exposed, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task WithoutConfiguration_NoCorsHeadersAreSent()
    {
        await using var app = new TestApp();
        using var client = app.CreateClient();
        using var post = new HttpRequestMessage(HttpMethod.Post, Route) { Content = new StringContent("id\n1\n", Encoding.UTF8, "text/csv") };
        post.Headers.Add("Origin", Origin);
        using var response = await client.SendAsync(post);
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.False(response.Headers.Contains("Access-Control-Allow-Origin"));
    }
}

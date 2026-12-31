using System.Net.Sockets;
using System.Text;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Evariops.IO.Rings.Tests;

namespace Evariops.IO.Rings.Kestrel.Tests;

/// <summary>One line in an application, wherever it runs: on the rings where they are, on Kestrel's sockets elsewhere.</summary>
public class FallbackTests
{
    [Fact]
    public void The_library_references_no_lock_and_no_blocking_wait()
    {
        IEnumerable<string> found = NoLocks.LocksIn(typeof(RingKestrelOptions).Assembly);
        Assert.True(!found.Any(), "Evariops.IO.Rings.Kestrel must not lock: " + string.Join(", ", found));
    }

    [Fact]
    public void No_connection_has_a_timer() => Assert.Empty(NoLocks.TimersIn(typeof(RingKestrelOptions).Assembly));

    [Fact]
    public void No_field_is_read_while_half_of_it_is_written()
    {
        const string Setting = "the application, before its server starts";
        IEnumerable<string> found = TornFields.In(typeof(RingKestrelOptions).Assembly,
            ("RingKestrelOptions.MaxReadBufferSize", Setting), ("RingKestrelOptions.MaxWriteBufferSize", Setting),
            ("RingKestrelOptions.MaxUnsentSize", Setting), ("RingKestrelOptions.CloseTimeout", Setting));
        Assert.True(!found.Any(), string.Join(Environment.NewLine, found));
    }

    // Where a run is meant to test the rings, a machine that lost io_uring must not pass for one where all is well
    [Fact]
    public void The_rings_are_tested_where_they_are_expected()
    {
        if (Environment.GetEnvironmentVariable("EVARIOPS_IO_RINGS_TEST_ENGINE") == "io_uring")
            Assert.Null(Rings.Missing);
    }

    private static async Task<string> Ask(WebApplicationBuilder builder, Func<HttpContext, string> answer)
    {
        await using WebApplication app = builder.Build();
        app.Run(context => context.Response.WriteAsync(answer(context)));
        await app.StartAsync();
        using var http = new HttpClient();
        string said = await http.GetStringAsync(app.Urls.First()).WaitAsync(Served.Guard);
        await app.StopAsync();
        return said;
    }

    private static string OnRings(HttpContext context) => context.Features.Get<IRingConnectionFeature>() is null ? "sockets" : "rings";

    // Kestrel asks the last factory registered first: whichever of the two calls comes first, the rings must be the last
    [RingsTheory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task One_line_puts_kestrel_on_the_rings_wherever_it_is(bool before)
    {
        WebApplicationBuilder builder = before ? WebApplication.CreateEmptyBuilder(new WebApplicationOptions()) : WebApplication.CreateBuilder();
        builder.WebHost.UseRings();
        if (before)
            builder.WebHost.UseKestrel();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        Assert.Equal("rings", await Ask(builder, OnRings));
    }

    [Fact]
    public async Task A_pool_without_io_uring_leaves_kestrel_to_its_sockets_and_says_why()
    {
        // On Windows, whose rings carry no socket, the pool is an ordinary one
        await using Served server = await Served.Start(context => context.Response.WriteAsync(OnRings(context)),
            pool: new RingPool(new RingPoolOptions { Rings = 1, LinuxBackend = LinuxBackend.Threads }));
        using Socket client = await server.Connect();
        await client.Get();
        Assert.Equal("sockets", Encoding.ASCII.GetString((await client.Answer()).Body));
        if (OperatingSystem.IsLinux())
            Assert.Contains("does not run on io_uring", server.Log.ToString(), StringComparison.Ordinal);
    }

    // A program that serves the files of a pool does so on every system, its connections on the rings or not
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_file_of_a_pool_leaves_by_kestrel_s_sockets_too(bool buffered)
    {
        byte[] content = Wire.Bytes(200_001);
        string path = Path.Combine(AppContext.BaseDirectory, $"fallback-{Guid.NewGuid():n}.bin");
        await File.WriteAllBytesAsync(path, content);
        try
        {
            var pool = new RingPool(new RingPoolOptions { Rings = 1, LinuxBackend = LinuxBackend.Threads });
            using RingFile file = RingFile.Open(path, FileMode.Open, FileAccess.Read, buffered: buffered, pool: pool);
            await using Served server = await Served.Start(context => context.Request.Path == "/part"
                ? context.Response.SendFileAsync(file, 4_097, 150_000)
                : context.Response.SendFileAsync(file), pool: pool);
            foreach ((string asked, byte[] expected) in new[] { ("/", content), ("/part", content[4_097..154_097]) })
            {
                using Socket client = await server.Connect();
                await client.Get(asked);
                Wire.Same(expected, (await client.Answer()).Body);
            }
        }
        finally
        {
            File.Delete(path);
        }
    }

    [RingsFact]
    public async Task An_address_that_is_not_of_ip_stays_with_kestrel_s_sockets()
    {
        string path = Path.Combine(Path.GetTempPath(), $"rings-{Guid.NewGuid():n}.sock");
        WebApplicationBuilder builder = WebApplication.CreateEmptyBuilder(new WebApplicationOptions());
        builder.WebHost.UseRings();
        builder.WebHost.UseKestrelCore().ConfigureKestrel(k => k.ListenUnixSocket(path));
        await using WebApplication app = builder.Build();
        app.Run(context => context.Response.WriteAsync(OnRings(context)));
        await app.StartAsync();
        using var client = new Socket(AddressFamily.Unix, SocketType.Stream, ProtocolType.Unspecified);
        await client.ConnectAsync(new UnixDomainSocketEndPoint(path));
        await client.Get();
        var buffer = new byte[4096];
        Assert.Contains("sockets", Encoding.ASCII.GetString(buffer, 0, await client.ReceiveAsync(buffer).WaitAsync(Served.Guard)), StringComparison.Ordinal);
        await app.StopAsync();
    }
}

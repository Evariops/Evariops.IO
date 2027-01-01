using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Text;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.AspNetCore.Server.Kestrel.Https;
using Microsoft.Extensions.DependencyInjection;
using static Evariops.IO.Rings.Kestrel.Tests.Served;

namespace Evariops.IO.Rings.Kestrel.Tests;

/// <summary>What a client of the rings changes for those who use it: nothing but where their code runs.</summary>
public sealed class RingHttpClientTests
{
    /// <summary>A server on one ring, whose requests run <paramref name="serve"/> there; returns once one did.</summary>
    private static async Task OnRing(Func<HttpContext, Task> serve)
    {
        bool ran = false;
        Exception? failure = null;
        await using Served server = await Start(async context =>
        {
            if (SynchronizationContext.Current is RingRequestContext && !ran)
            {
                ran = true;
                try
                {
                    await serve(context);
                }
                catch (Exception e)
                {
                    failure = e;
                }
            }

            await context.Response.WriteAsync("done");
        }, pool: new RingPool(new RingPoolOptions { Rings = 1, InlineBackoffFactor = 2 }));
        using Socket client = await server.Connect();
        for (int i = 0; i < 100 && !ran; i++)
        {
            await client.Get("/");
            await client.Answer().WaitAsync(Guard);
        }

        Assert.True(ran, "No request ran on the ring: this test says nothing");
        if (failure is not null)
            throw new InvalidOperationException("The request failed", failure);
    }

    private static Task<Served> Echo(Action<ListenOptions>? listen = null) => Start(static async context =>
    {
        if (context.Request.Path == "/again")
        {
            context.Response.Redirect("/", permanent: false, preserveMethod: true);
            return;
        }

        if (context.Request.Path == "/private" && context.Request.Headers.Authorization.Count == 0)
        {
            context.Response.StatusCode = 401;
            context.Response.Headers.WWWAuthenticate = "Basic realm=\"a\"";
            return;
        }

        using var reader = new StreamReader(context.Request.Body);
        string body = await reader.ReadToEndAsync();
        await context.Response.WriteAsync($"{context.Request.ContentType}|{context.Request.ContentLength}|{context.Request.Headers["X-Mine"]}|{body}");
    }, listen);

    private static string Where() => (RingThread.Current, SynchronizationContext.Current) switch
    {
        (null, _) => "pool",
        (_, RingRequestContext) => "told",
        _ => "untold",
    };

    // ---- What the application writes ------------------------------------------------------------------------

    private sealed class Mine(string text, long? length) : HttpContent
    {
        public bool IsDisposed { get; private set; }

        protected override Task SerializeToStreamAsync(Stream stream, TransportContext? context) => stream.WriteAsync(Encoding.UTF8.GetBytes(text)).AsTask();

        protected override bool TryComputeLength(out long known)
        {
            known = length ?? 0;
            return length is not null;
        }

        protected override void Dispose(bool disposing)
        {
            IsDisposed = true;
            base.Dispose(disposing);
        }
    }

    // It leaves in something of the library's, that stays in the request: whoever looks at it there is to find the same
    [RingsTheory]
    [InlineData("/", null)]
    [InlineData("/", 5L)]
    [InlineData("/again", 5L)]
    public Task A_content_leaves_as_it_is_and_reads_as_it_did(string path, long? length) => OnRing(async _ =>
    {
        await using Served back = await Echo();
        using var http = new RingHttpClient { BaseAddress = back.Url };
        using var content = new Mine("hello", length);
        content.Headers.TryAddWithoutValidation("Content-Type", "text/mine");
        content.Headers.TryAddWithoutValidation("X-Mine", ["a", "b"]);
        using var request = new HttpRequestMessage(HttpMethod.Post, path) { Content = content };
        using HttpResponseMessage answer = await http.SendAsync(request);
        Assert.Equal($"text/mine|{length}|a, b|hello", (await answer.Content.ReadAsStringAsync()).Replace("a,b", "a, b", StringComparison.Ordinal));
        HttpContent after = request.Content!;
        Assert.Same(after, answer.RequestMessage!.Content);
        Assert.Equal(length ?? 5, after.Headers.ContentLength ?? 5);
        Assert.Equal("text/mine", after.Headers.ContentType!.ToString());
        Assert.Equal(["a", "b"], after.Headers.GetValues("X-Mine"));
        using (var reader = new StreamReader(await after.ReadAsStreamAsync()))
            Assert.Equal("hello", await reader.ReadToEndAsync());
        Assert.Equal("hello", await after.ReadAsStringAsync());
        Assert.False(content.IsDisposed);
        request.Dispose();
        Assert.True(content.IsDisposed);
    });

    // A handler that tries again sends the same request, and a stream of .NET's own class reads as such
    [RingsTheory]
    [InlineData(false)]
    [InlineData(true)]
    public Task A_request_that_is_sent_again_leaves_whole(bool stream) => OnRing(async _ =>
    {
        await using Served back = await Echo();
        using var http = new RingHttpClient(null, new Twice()) { BaseAddress = back.Url };
        using HttpContent content = stream ? new StreamContent(new MemoryStream("hello"u8.ToArray())) : new Mine("hello", 5);
        using var request = new HttpRequestMessage(HttpMethod.Post, "/") { Content = content };
        using HttpResponseMessage answer = await http.SendAsync(request);
        Assert.Equal("|5||hello", await answer.Content.ReadAsStringAsync());
        Assert.Equal("hello", await request.Content!.ReadAsStringAsync());
        using var reader = new StreamReader(await request.Content.ReadAsStreamAsync());
        Assert.Equal("hello", await reader.ReadToEndAsync());
    });

    private sealed class Twice : DelegatingHandler
    {
        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            (await base.SendAsync(request, cancellationToken)).Dispose();
            HttpContent once = request.Content!;
            HttpResponseMessage answer = await base.SendAsync(request, cancellationToken);
            Assert.Same(once, request.Content); // not one around the other
            return answer;
        }
    }

    // .NET waits for the end of a stream's content before it returns an answer over HTTP/2, for the caller then disposes the stream
    [RingsFact]
    public Task Over_http2_an_answer_does_not_come_before_the_end_of_a_stream() => OnRing(async _ =>
    {
        await using Served back = await Start(async context =>
        {
            await context.Response.StartAsync();
            await context.Response.Body.FlushAsync();
            await context.Request.Body.CopyToAsync(Stream.Null);
        }, l => l.Protocols = HttpProtocols.Http2);
        using var http = new RingHttpClient { BaseAddress = back.Url };
        var slow = new Slow();
        using var request = new HttpRequestMessage(HttpMethod.Post, "/") { Content = new StreamContent(slow), Version = HttpVersion.Version20, VersionPolicy = HttpVersionPolicy.RequestVersionExact };
        using HttpResponseMessage answer = await http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead);
        Assert.True(slow.IsOver);
    });

    private sealed class Slow : MemoryStream
    {
        private int _left = 5;

        public bool IsOver { get; private set; }

        public override bool CanSeek => false; // it does not know its length

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            await Task.Delay(20, cancellationToken);
            IsOver = _left == 0;
            return _left-- > 0 ? buffer.Length : 0; // enough for .NET to send the headers with the first one
        }
    }

    // ---- What .NET calls back -------------------------------------------------------------------------------

    [RingsTheory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task What_checks_a_certificate_has_the_context_of_its_request(bool shared)
    {
        await using Served back = await Echo(static l => l.UseHttps(new HttpsConnectionAdapterOptions
        {
            ServerCertificateSelector = static (_, _) =>
            {
                Thread.Sleep(20); // its bytes then come to a client that waits for them, on the ring
                return s_certificate;
            },
        }));
        var seen = new List<string>();
        var options = new SslClientAuthenticationOptions
        {
            RemoteCertificateValidationCallback = (_, _, _, _) =>
            {
                lock (seen)
                    seen.Add(Where());
                return true;
            },
        };
        int calls = 0;
        for (int requests = 0; requests < 50 && !seen.Contains("told"); requests++) // one that other threads resumed twice stays with them, whatever it calls next: the next one begins on the ring again
        {
            await OnRing(async _ =>
            {
                for (int i = 0; i < 5; i++, calls++)
                {
                    using var http = new RingHttpClient(h => h.SslOptions = shared ? options : new SslClientAuthenticationOptions { RemoteCertificateValidationCallback = options.RemoteCertificateValidationCallback });
                    Assert.Equal("||||", (await http.GetStringAsync($"https://localhost:{back.At.Port}/")) + "|");
                }
            });
        }

        Assert.True(seen.Count == calls && seen.Contains("told") && !seen.Contains("untold"), string.Join(' ', seen));
    }

    private static readonly System.Security.Cryptography.X509Certificates.X509Certificate2 s_certificate = ServerTests.Certificate();

    private sealed class Credentials(List<string> seen) : ICredentials
    {
        public NetworkCredential GetCredential(Uri uri, string authType)
        {
            seen.Add(Where());
            return new NetworkCredential("a", "b");
        }
    }

    private sealed class Proxy(List<string> seen) : IWebProxy
    {
        public ICredentials? Credentials { get; set; }

        public Uri? GetProxy(Uri destination) => null;

        public bool IsBypassed(Uri host)
        {
            seen.Add(Where());
            return true;
        }
    }

    [RingsTheory]
    [InlineData("credentials")]
    [InlineData("encodings")]
    [InlineData("proxy")]
    public Task What_the_settings_call_back_has_the_context_of_its_request(string what) => OnRing(async _ =>
    {
        await using Served back = await Echo();
        var seen = new List<string>();
        using var http = new RingHttpClient(h =>
        {
            switch (what)
            {
                case "credentials":
                    h.Credentials = new Credentials(seen);
                    break;
                case "encodings":
                    h.ResponseHeaderEncodingSelector = (_, _) =>
                    {
                        seen.Add(Where());
                        return null;
                    };
                    break;
                default:
                    h.Proxy = new Proxy(seen);
                    break;
            }
        }) { BaseAddress = back.Url };
        for (int i = 0; i < 5; i++)
        {
            using HttpResponseMessage answer = await http.GetAsync("/private").ConfigureAwait(false);
            seen.Add(Where());
            Assert.Equal(what == "credentials" ? HttpStatusCode.OK : HttpStatusCode.Unauthorized, answer.StatusCode);
        }

        Assert.True(seen.Count > 5 && !seen.Contains("untold"), string.Join(' ', seen));
    });

    [RingsFact]
    public Task The_settings_are_made_with_the_context_of_the_request() => OnRing(async _ =>
    {
        await using Served back = await Echo();
        var seen = new List<string>();
        using var http = new RingHttpClient(_ => seen.Add(Where())) { BaseAddress = back.Url };
        seen.Clear(); // those of its making
        await http.GetStringAsync("/");
        Assert.Equal(["told"], seen);
    });

    // ---- What flows -----------------------------------------------------------------------------------------

    private static readonly AsyncLocal<string?> s_mine = new();

    private sealed class Reads(List<string?> seen) : DelegatingHandler
    {
        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            seen.Add(s_mine.Value);
            HttpResponseMessage answer = await base.SendAsync(request, cancellationToken).ConfigureAwait(false);
            seen.Add(s_mine.Value);
            return answer;
        }
    }

    [RingsTheory]
    [InlineData(false)]
    [InlineData(true)]
    public Task The_values_of_the_request_flow_through_a_call(bool suppressed) => OnRing(async _ =>
    {
        await using Served back = await Echo();
        var seen = new List<string?>();
        using var http = new RingHttpClient(null, new Reads(seen)) { BaseAddress = back.Url };
        for (int i = 0; i < 3; i++)
        {
            s_mine.Value = "mine" + i;
            string where = Where();
            Task<string> call;
            if (suppressed)
            {
                using (ExecutionContext.SuppressFlow())
                    call = http.GetStringAsync("/");
            }
            else
            {
                call = http.GetStringAsync("/");
            }

            Assert.Equal("mine" + i, s_mine.Value);
            Assert.Null(RingRequestContext.OfCall);
            Assert.Equal(where, Where());
            await call.ConfigureAwait(false);
            Assert.Equal("mine" + i, s_mine.Value);
            Assert.Null(RingRequestContext.OfCall);
            Assert.NotEqual("untold", Where());
        }

        if (!suppressed)
            Assert.Equal(["mine0", "mine0", "mine1", "mine1", "mine2", "mine2"], seen);
    });

    private sealed class Tells : HttpContent
    {
        protected override Task SerializeToStreamAsync(Stream stream, TransportContext? context) => stream.WriteAsync(Encoding.UTF8.GetBytes(s_mine.Value ?? "none")).AsTask();

        protected override bool TryComputeLength(out long length)
        {
            length = 0;
            return false;
        }
    }

    // The flow of a call is kept for the next one of the same request: never for one that has other values
    [RingsTheory]
    [InlineData("/")]
    [InlineData("/again")]
    public Task Each_call_has_the_values_of_its_moment(string path) => OnRing(async _ =>
    {
        await using Served back = await Echo();
        using var http = new RingHttpClient { BaseAddress = back.Url };
        foreach (string? mine in (string?[])["a", "a", "b", null, null, "c", null, "a"])
        {
            s_mine.Value = mine;
            using HttpResponseMessage answer = await http.PostAsync(path, new Tells());
            Assert.Equal($"|||{mine ?? "none"}", await answer.Content.ReadAsStringAsync());
        }
    });

    // The mark of a call names the context of its request. .NET opens a connection in the flow of the call that needs it first: that flow is not to last as long as the connection
    [RingsTheory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task A_connection_of_the_client_does_not_keep_the_request_that_opened_it(int version)
    {
        await using Served back = await Echo(l => l.Protocols = version == 2 ? HttpProtocols.Http2 : HttpProtocols.Http1);
        using var http = new RingHttpClient { BaseAddress = back.Url, DefaultRequestVersion = new Version(version, version == 2 ? 0 : 1), DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact };
        WeakReference? server = null;
        await using Served front = await Start(async context =>
        {
            if (SynchronizationContext.Current is RingRequestContext && server is null)
            {
                server = new WeakReference(context.Features);
                await http.GetStringAsync("/");
            }

            await context.Response.WriteAsync("done");
        }, pool: new RingPool(new RingPoolOptions { Rings = 1, InlineBackoffFactor = 2 }));
        while (server is null)
        {
            using Socket client = await front.Connect();
            await client.Get("/");
            await client.Answer().WaitAsync(Guard);
        }

        for (int i = 0; i < 100 && server.IsAlive; i++)
        {
            using (Socket other = await front.Connect()) // the ring looks at what it has served last
            {
                await other.Get("/");
                await other.Answer().WaitAsync(Guard);
            }

            front.ForgetConnections();
            GC.Collect();
            await Task.Delay(20);
        }

        Assert.False(server.IsAlive, "The connection that opened it is still there");
    }

    // ---- The factory ------------------------------------------------------------------------------------------

    private static ServiceProvider Services(Action<IServiceCollection> add)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        add(services);
        return services.BuildServiceProvider();
    }

    private sealed class Typed(HttpClient http)
    {
        public HttpClient Http => http;
    }

    [Fact]
    public async Task The_factorys_clients_keep_their_settings_and_handlers()
    {
        await using Served back = await Echo();
        var seen = new List<string?>();
        await using ServiceProvider services = Services(s =>
        {
            s.AddHttpClient("plain", c => c.BaseAddress = back.Url).UseRings(h => h.MaxConnectionsPerServer = 3);
            s.AddHttpClient<Typed>(c => c.BaseAddress = back.Url).UseRings().AddHttpMessageHandler(() => new Reads(seen));
            s.AddHttpClient("sockets", c => c.BaseAddress = back.Url);
        });
        var factory = services.GetRequiredService<IHttpClientFactory>();
        s_mine.Value = "flows";
        foreach (HttpClient http in (HttpClient[])[factory.CreateClient("plain"), services.GetRequiredService<Typed>().Http, factory.CreateClient("sockets"), factory.CreateClient("plain")])
        {
            Assert.Equal(back.Url, http.BaseAddress);
            Assert.Equal("||||", (await http.GetStringAsync("/")) + "|");
        }

        Assert.Equal(["flows", "flows"], seen);
        if (OperatingSystem.IsLinux())
        {
            Assert.IsType<RingHttpClient>(factory.CreateClient("plain"));
            Assert.IsNotType<RingHttpClient>(factory.CreateClient("sockets"));
        }

        factory.CreateClient("plain").Dispose(); // its handlers are the factory's, and serve the others
        Assert.Equal("|||", await factory.CreateClient("plain").GetStringAsync("/"));
    }

    private sealed class Own : IHttpClientFactory
    {
        public HttpClient CreateClient(string name) => new() { DefaultRequestVersion = new Version(1, 0) };
    }

    [Fact]
    public async Task A_factory_of_the_applications_own_is_left_alone()
    {
        await using ServiceProvider services = Services(static s =>
        {
            s.AddSingleton<IHttpClientFactory, Own>();
            s.AddHttpClient("a").UseRings();
        });
        Assert.IsType<Own>(services.GetRequiredService<IHttpClientFactory>());
    }

    // ---- Its handlers -----------------------------------------------------------------------------------------

    private sealed class Names(string name, List<string> seen) : DelegatingHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            seen.Add(name);
            return base.SendAsync(request, cancellationToken);
        }

        protected override void Dispose(bool disposing)
        {
            seen.Add("-" + name);
            base.Dispose(disposing);
        }
    }

    [Fact]
    public async Task Its_handlers_are_called_in_order_and_disposed_with_it()
    {
        await using Served back = await Echo();
        var seen = new List<string>();
        using (var http = new RingHttpClient(null, new Names("a", seen), new Names("b", seen)) { BaseAddress = back.Url })
            await http.GetStringAsync("/");
        Assert.Equal(["a", "b", "-a", "-b"], seen);
    }

    [Fact]
    public void A_handler_of_another_chain_is_refused()
    {
        using var inner = new SocketsHttpHandler();
        using var used = new Reads([]) { InnerHandler = inner };
        Assert.Throws<ArgumentException>(() => new RingHttpClient(null, used));
        Assert.Throws<ArgumentNullException>(() => new RingHttpClient(null, (DelegatingHandler)null!));
        Assert.Same(inner, used.InnerHandler);
    }
}

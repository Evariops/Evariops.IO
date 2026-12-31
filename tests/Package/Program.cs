using Evariops.IO.Rings;
using Evariops.IO.Rings.Kestrel;
#if BLOCKS
using System.Net;
using Evariops.IO.Rings.Network;
#endif
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;

// A file read, then sent by a request that the rings serve
string path = Path.Combine(AppContext.BaseDirectory, "content");
await File.WriteAllTextAsync(path, new string('a', 5000));
using RingFile file = RingFile.Open(path);
#if BLOCKS
// For the analyzer to refuse (EVA1001): it knows each library by the name of its assembly
_ = file.ReadAsync(0, 4096).AsTask().Result;
_ = new RingTransport().Listen(new IPEndPoint(IPAddress.Loopback, 0)).AcceptAsync().AsTask().Result;
#endif

WebApplicationBuilder builder = WebApplication.CreateSlimBuilder();
builder.WebHost.UseRings().UseUrls("http://127.0.0.1:0");
await using WebApplication app = builder.Build();
app.Run(async context =>
{
    using IoLease read = await file.ReadAsync(0, 4096);
    context.Response.Headers["Rings"] = (context.Features.Get<IRingConnectionFeature>() is not null).ToString();
    await context.Response.Body.WriteAsync(read.Memory);
});
await app.StartAsync();
using var http = new HttpClient();
using HttpResponseMessage answer = await http.GetAsync(new Uri(app.Urls.Single()));
int length = (await answer.Content.ReadAsByteArrayAsync()).Length;
bool rings = answer.Headers.GetValues("Rings").Single() == "True";
Console.WriteLine($"{length} bytes, {(rings ? "from" : "not from")} the rings: {RingPool.Shared.Backend}");
return rings && length == 4096 ? 0 : 1;

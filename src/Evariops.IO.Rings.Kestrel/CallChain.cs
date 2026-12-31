using System.Runtime.Versioning;
using Microsoft.Extensions.Http.Logging;

namespace Evariops.IO.Rings.Kestrel;

/// <summary>
/// The handlers that a call goes through, from <see cref="HttpClient"/> to the rings. .NET's own go on without a context on a ring, those of the application or of a library with
/// theirs (<see cref="RingRequestContext"/>). Who calls whom is known when a client is made: something is put there between one kind and the other, and nothing has to guess.
/// </summary>
[SupportedOSPlatform("linux")]
internal static class CallChain
{
    /// <summary>Whether it is .NET's own, and only looks at the lines and the headers of a call.</summary>
    private static bool IsDotNets(DelegatingHandler handler) =>
        handler.GetType() is var type && (type == typeof(LoggingHttpMessageHandler) || type == typeof(LoggingScopeHttpMessageHandler));

    /// <summary>Puts what goes between them in <paramref name="handlers"/>, the outermost first, whose last calls the rings.</summary>
    public static void Weave(IList<DelegatingHandler> handlers)
    {
        bool callsDotNet = true, isAllDotNets = true;
        for (int i = handlers.Count - 1; i >= 0; i--)
        {
            bool isDotNets = IsDotNets(handlers[i]);
            if (!callsDotNet)
                handlers.Insert(i + 1, new ToTheApplication());
            else if (!isDotNets)
                handlers.Insert(i + 1, new ToDotNet());
            callsDotNet = isDotNets;
            isAllDotNets &= isDotNets;
        }

        handlers.Insert(0, callsDotNet ? new ToDotNet { IsAllDotNets = isAllDotNets } : new ToTheApplication());
    }

    /// <summary>Whether <see cref="Weave"/> made what is under <paramref name="handler"/>, and found .NET's handlers alone.</summary>
    public static bool IsAllDotNets(HttpMessageHandler handler) => handler is DelegatingHandler { InnerHandler: ToDotNet { IsAllDotNets: true } };

    /// <summary>
    /// Its caller is <see cref="HttpClient"/>, whose code then goes on as .NET's own. Only where all that it calls is .NET's: it reads the answers, and a handler of the application's
    /// may have written one (a cache), or put a stream of its own around it (a progress bar).
    /// </summary>
    internal sealed class FromHttpClient : DelegatingHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            if (SynchronizationContext.Current is RingRequestContext { Ring.IsCurrent: true } context)
                context.EnterDotNet();
            return base.SendAsync(request, cancellationToken);
        }
    }

    /// <summary>What it calls is .NET's own; who calls it is not known.</summary>
    private sealed class ToDotNet : DelegatingHandler
    {
        public bool IsAllDotNets { get; init; }

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            if (SynchronizationContext.Current is RingRequestContext { Ring.IsCurrent: true } context)
                return context.InDotNet(static call => call.Handler.CallNext(call.request, call.cancellationToken), (Handler: this, request, cancellationToken));
            return base.SendAsync(request, cancellationToken);
        }

        private Task<HttpResponseMessage> CallNext(HttpRequestMessage request, CancellationToken cancellationToken) => base.SendAsync(request, cancellationToken);
    }

    /// <summary>
    /// What it calls is the application's, or a library's, and ends with its context. Whoever awaits it without one (.NET's own code, most libraries) would be handed to the thread pool for
    /// that: it goes on right there instead, as after .NET's own code.
    /// </summary>
    private sealed class ToTheApplication : DelegatingHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            if (RingRequestContext.OfCall is not null)
                return RingRequestContext.InTheApplication(static call => call.Handler.CallNext(call.request, call.cancellationToken), (Handler: this, request, cancellationToken));
            if (SynchronizationContext.Current is RingRequestContext { Ring.IsCurrent: true })
                return CallNext(request, cancellationToken);
            return base.SendAsync(request, cancellationToken);
        }

        private async Task<HttpResponseMessage> CallNext(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            try
            {
                return await base.SendAsync(request, cancellationToken).ConfigureAwait(true);
            }
            finally
            {
                if (SynchronizationContext.Current is RingRequestContext { Ring.IsCurrent: true } context)
                    context.EnterDotNet();
            }
        }
    }
}

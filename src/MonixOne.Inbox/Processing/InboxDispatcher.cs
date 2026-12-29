using System.Diagnostics;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using MonixOne.Inbox.Registration;

namespace MonixOne.Inbox.Processing;

internal sealed class InboxDispatcher<TDbContext>(
    IServiceScopeFactory scopes,
    InboxCatalog<TDbContext> catalog,
    InboxStartupBarrier barrier,
    ILogger<InboxDispatcher<TDbContext>> logger
) : BackgroundService
    where TDbContext : DbContext
{
    private readonly string _worker = $"{Environment.MachineName}:{Guid.NewGuid():N}";

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await barrier.WaitAsync(stoppingToken);
        // Each slot owns a fresh scope per operation; the database coordinates replicas and object ordering.
        var tasks = catalog
            .Handlers.Where(x => x.Enabled)
            .SelectMany(handler =>
                Enumerable
                    .Range(0, handler.Processing.MaxParallelObjects)
                    .Select(_ => RunAsync(handler, stoppingToken))
            );
        await Task.WhenAll(tasks);
    }

    internal static TimeSpan NextIdleDelay(TimeSpan delay, TimeSpan interval, TimeSpan limit)
    {
        var ceiling = Math.Min(delay.Ticks * 2, limit.Ticks);
        // Keep idle replicas from polling in lockstep, even at the ceiling.
        return TimeSpan.FromTicks(
            Random.Shared.NextInt64(Math.Max(interval.Ticks, ceiling - ceiling / 10), ceiling + 1)
        );
    }

    private async Task RunAsync(
        InboxHandlerRegistration<TDbContext> handler,
        CancellationToken token
    )
    {
        var failures = 0;
        var interval = handler.Processing.PollInterval;
        var idle = interval;
        long? receivedAt = null;
        while (!token.IsCancellationRequested)
        {
            var delay = idle;
            try
            {
                await using var scope = scopes.CreateAsyncScope();
                var processor = scope.ServiceProvider.GetRequiredService<
                    InboxProcessor<TDbContext>
                >();
                var processed = await processor.ProcessOneAsync(handler, _worker, token);
                failures = 0;
                if (processed)
                {
                    idle = interval;
                    continue;
                }
            }
            catch (OperationCanceledException) when (token.IsCancellationRequested)
            {
                break;
            }
            catch (Exception error)
            {
                idle = interval;
                failures = Math.Min(failures + 1, 6);
                delay = TimeSpan.FromSeconds(1 << (failures - 1));
                logger.LogWarning(
                    "OrderedInbox processing infrastructure failed ({ErrorType}) for {HandlerId}; "
                        + "retrying in {Delay}, worker {WorkerInstanceId}.",
                    error.GetType().Name,
                    handler.Id,
                    delay,
                    _worker
                );
            }
            try
            {
                if (failures != 0 || handler.PollLimit == interval)
                {
                    await Task.Delay(delay, token);
                    continue;
                }

                if (await handler.WaitForWorkAsync(delay, token))
                {
                    receivedAt = Stopwatch.GetTimestamp();
                    idle = interval;
                }
                else if (
                    receivedAt is null
                    || Stopwatch.GetElapsedTime(receivedAt.Value)
                        >= handler.Processing.StartupReorderWindow
                )
                {
                    idle = NextIdleDelay(delay, interval, handler.PollLimit);
                }
            }
            catch (OperationCanceledException) when (token.IsCancellationRequested)
            {
                break;
            }
        }
    }
}

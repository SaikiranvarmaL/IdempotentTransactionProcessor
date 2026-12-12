using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using TransactionProcessor.Application;
using TransactionProcessor.Infrastructure;
using TransactionProcessor.Worker;

var host = Host.CreateDefaultBuilder(args)
    .ConfigureServices(services =>
    {
        var policy = new SequenceStartPolicy(new Dictionary<string, long> { ["ACC-203"] = 4 });
        var store = new InMemoryTransactionStore(policy);
        store.FailNextAttempts("TXN-2005", 1);
        services.AddSingleton<ISequenceStartPolicy>(policy);
        services.AddSingleton<ITransactionStore>(store);
        services.AddSingleton<ITransactionSource, JsonTransactionSource>();
        services.AddSingleton<IRetryPolicy>(_ => new ExponentialRetryPolicy(3, TimeSpan.FromMilliseconds(10)));
        services.AddSingleton<IOrderingStrategy, SequenceBufferingStrategy>();
        services.AddSingleton<IRequestValidator, DefaultRequestValidator>();
        services.AddSingleton<IIdempotencyService, IdempotencyService>();
        services.AddSingleton<ITransactionProcessor, TransactionProcessor.Application.TransactionProcessor>();
        services.AddHostedService<TransactionWorker>();
    })
    .Build();
await host.RunAsync();

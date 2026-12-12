using System.Text.Json;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using TransactionProcessor.Application;
using TransactionProcessor.Domain;
using TransactionProcessor.Infrastructure;

namespace TransactionProcessor.Worker;

/// <summary>Loads the assessment batch, processes it, and prints an audit and summary report.</summary>
public sealed class TransactionWorker(ITransactionSource source, ITransactionProcessor processor, ITransactionStore store, ILogger<TransactionWorker> logger, IHostApplicationLifetime lifetime) : BackgroundService
{
    /// <inheritdoc />
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var transactions = await source.ReadAsync(stoppingToken);
        foreach (var request in transactions)
        {
            var status = await processor.ProcessAsync(request, stoppingToken);
            var audit = new { timestamp = DateTimeOffset.UtcNow, eventName = status == TransactionStatus.PENDING_SEQUENCE ? "OutOfOrderBuffered" : "TransactionProcessed", transactionId = request.TransactionId, requestId = request.RequestId, accountId = LogSanitizer.Mask(request.AccountId), sequence = request.SequenceNumber, status = status.ToString() };
            Console.WriteLine(JsonSerializer.Serialize(audit));
        }

        var stalled = await processor.GetStalledAsync(stoppingToken);
        foreach (var item in stalled)
            Console.WriteLine(JsonSerializer.Serialize(new { eventName = "STALLED_MISSING_SEQUENCE", accountId = LogSanitizer.Mask(item.AccountId), transactionId = item.TransactionId, sequence = item.SequenceNumber, missingSequence = item.MissingSequenceNumber }));

        var snapshot = await store.GetSnapshotAsync(stoppingToken);
        var report = new { report = "ProcessingSummary", statuses = snapshot.StatusCounts.ToDictionary(x => x.Key.ToString(), x => x.Value), balances = snapshot.Balances.ToDictionary(x => x.Key, x => x.Value), attempts = snapshot.AttemptsByTransaction, snapshot.DuplicateCount, snapshot.RetryCount, snapshot.ProcessedCount, stalledCount = stalled.Count };
        Console.WriteLine(JsonSerializer.Serialize(report, new JsonSerializerOptions { WriteIndented = true }));
        logger.LogInformation("Batch processing completed with {ProcessedCount} processed and {DuplicateCount} duplicates", snapshot.ProcessedCount, snapshot.DuplicateCount);
        lifetime.StopApplication();
    }
}

/// <summary>Masks account identifiers for audit output.</summary>
public static class LogSanitizer
{
    /// <summary>Returns a masked account id preserving only the final three characters.</summary>
    public static string Mask(string accountId) => accountId.Length <= 3 ? "***" : $"{accountId[..Math.Max(0, accountId.Length - 3)]}***{accountId[^3..]}";
}

/// <summary>Exact deterministic L2 assessment transactions.</summary>
public static class AssessmentData
{
    /// <summary>Creates the prescribed sample batch.</summary>
    public static IReadOnlyList<TransactionRequest> Create()
    {
        var now = DateTimeOffset.Parse("2026-01-01T00:00:00Z");
        return [
            new("TXN-2002", "REQ-2", "ACC-201", TransactionType.DEBIT, 40, "USD", 2, now.AddSeconds(2)),
            new("TXN-2001", "REQ-1", "ACC-201", TransactionType.CREDIT, 100, "USD", 1, now.AddSeconds(1)),
            new("TXN-2002", "REQ-2-DUP", "ACC-201", TransactionType.DEBIT, 40, "USD", 2, now.AddSeconds(3)),
            new("TXN-2003", "REQ-3", "ACC-201", TransactionType.CREDIT, 25, "USD", 3, now.AddSeconds(4)),
            new("TXN-2004", "REQ-4", "ACC-202", TransactionType.DEBIT, -10, "USD", 4, now.AddSeconds(5)),
            new("TXN-2005", "REQ-5", "ACC-203", TransactionType.CREDIT, 500, "USD", 5, now.AddSeconds(6))
        ];
    }
}

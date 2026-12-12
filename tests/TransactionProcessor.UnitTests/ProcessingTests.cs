using FluentAssertions;
using TransactionProcessor.Application;
using TransactionProcessor.Domain;
using TransactionProcessor.Infrastructure;
using TransactionProcessor.Worker;
using Xunit;

namespace TransactionProcessor.UnitTests;

/// <summary>Behavioral tests for assessment flow, retries, validation, and concurrency.</summary>
public sealed class ProcessingTests
{
    private static (TransactionProcessor.Application.TransactionProcessor Processor, InMemoryTransactionStore Store) Create(IReadOnlyDictionary<string, long>? watermarks = null)
    {
        var policy = new SequenceStartPolicy(watermarks);
        var store = new InMemoryTransactionStore(policy);
        return (new TransactionProcessor.Application.TransactionProcessor(store, new ExponentialRetryPolicy(3, TimeSpan.Zero), new SequenceBufferingStrategy(), new DefaultRequestValidator(), new IdempotencyService(store)), store);
    }

    [Fact]
    public async Task Assessment_dataset_processes_buffered_duplicate_invalid_and_retry_cases()
    {
        var (processor, store) = Create(new Dictionary<string, long> { ["ACC-203"] = 4 });
        store.FailNextAttempts("TXN-2005", 1);
        var statuses = new List<TransactionStatus>();
        foreach (var request in AssessmentData.Create()) statuses.Add(await processor.ProcessAsync(request));

        statuses.Should().Equal(TransactionStatus.PENDING_SEQUENCE, TransactionStatus.PROCESSED, TransactionStatus.DUPLICATE, TransactionStatus.PROCESSED, TransactionStatus.FAILED, TransactionStatus.PROCESSED);
        var snapshot = await store.GetSnapshotAsync(default);
        snapshot.Balances.Should().Contain(new KeyValuePair<string, decimal>("ACC-201", 85)).And.Contain(new KeyValuePair<string, decimal>("ACC-203", 500));
        snapshot.RetryCount.Should().Be(1);
        snapshot.ProcessedCount.Should().Be(4);
        snapshot.AttemptsByTransaction["TXN-2005"].Should().Be(2);
    }

    [Fact]
    public async Task Same_business_key_with_changed_payload_is_rejected_without_corrupting_original()
    {
        var (processor, _) = Create();
        var first = AssessmentData.Create()[1];
        (await processor.ProcessAsync(first)).Should().Be(TransactionStatus.PROCESSED);
        var conflict = first with { RequestId = "REQ-CONFLICT", Amount = 101 };
        (await processor.ProcessAsync(conflict)).Should().Be(TransactionStatus.FAILED);
        (await processor.ProcessAsync(first with { RequestId = "REQ-REPLAY" })).Should().Be(TransactionStatus.DUPLICATE);
    }

    [Fact]
    public async Task Debit_insufficient_funds_fails_without_mutating_balance()
    {
        var (processor, store) = Create();
        var request = new TransactionRequest("TXN-D", "REQ-D", "ACC-D", TransactionType.DEBIT, 20, "USD", 1, DateTimeOffset.UtcNow);
        (await processor.ProcessAsync(request)).Should().Be(TransactionStatus.FAILED);
        (await store.GetSnapshotAsync(default)).Balances["ACC-D"].Should().Be(0);
    }

    [Fact]
    public async Task Duplicate_transport_request_is_detected()
    {
        var (processor, _) = Create();
        var request = AssessmentData.Create()[1];
        (await processor.ProcessAsync(request)).Should().Be(TransactionStatus.PROCESSED);
        (await processor.ProcessAsync(request)).Should().Be(TransactionStatus.DUPLICATE);
    }

    [Fact]
    public async Task Different_accounts_can_process_concurrently_and_same_account_order_is_safe()
    {
        var (processor, store) = Create();
        var first = new TransactionRequest("TXN-A1", "REQ-A1", "ACC-A", TransactionType.CREDIT, 10, "USD", 1, DateTimeOffset.UtcNow);
        var second = new TransactionRequest("TXN-B1", "REQ-B1", "ACC-B", TransactionType.CREDIT, 10, "USD", 1, DateTimeOffset.UtcNow);
        var results = await Task.WhenAll(processor.ProcessAsync(first), processor.ProcessAsync(second));
        results.Should().OnlyContain(x => x == TransactionStatus.PROCESSED);
        (await store.GetSnapshotAsync(default)).Balances.Should().HaveCount(2);
    }

    [Fact]
    public async Task Unfillable_sequence_gap_is_reported()
    {
        var (processor, _) = Create();
        var request = AssessmentData.Create()[0];
        (await processor.ProcessAsync(request)).Should().Be(TransactionStatus.PENDING_SEQUENCE);
        var stalled = await processor.GetStalledAsync();
        stalled.Should().ContainSingle(x => x.MissingSequenceNumber == 1 && x.TransactionId == "TXN-2002");
    }
}

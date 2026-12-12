using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using TransactionProcessor.Domain;

namespace TransactionProcessor.Application;

/// <summary>Coordinates per-account sequence ordering and idempotent transaction processing.</summary>
public interface ITransactionProcessor
{
    /// <summary>Accepts one transaction and returns its terminal or buffered status.</summary>
    Task<TransactionStatus> ProcessAsync(TransactionRequest request, CancellationToken cancellationToken = default);
    /// <summary>Describes buffered sequence gaps remaining after ingestion.</summary>
    Task<IReadOnlyList<StalledTransaction>> GetStalledAsync(CancellationToken cancellationToken = default);
}
/// <summary>Supplies transaction requests from a batch or message source.</summary>
public interface ITransactionSource
{
    /// <summary>Reads the next set of requests.</summary>
    Task<IReadOnlyList<TransactionRequest>> ReadAsync(CancellationToken cancellationToken = default);
}

/// <summary>Identifies a buffered transaction and the sequence blocking it.</summary>
public sealed record StalledTransaction(string AccountId, string TransactionId, long SequenceNumber, long MissingSequenceNumber);
/// <summary>Atomic boundary for ledger, journal, watermark, and idempotency persistence.</summary>
public interface IUnitOfWork
{
    /// <summary>Atomically commits one eligible transaction.</summary>
    Task CommitAsync(TransactionRequest request, string payloadHash, DateTimeOffset processedAt, CancellationToken cancellationToken);
}
/// <summary>Atomic storage and account-partitioning boundary.</summary>
public interface ITransactionStore : IUnitOfWork
{
    Task<IAsyncDisposable> LockAccountAsync(string accountId, CancellationToken cancellationToken);
    Task<bool> TryRegisterRequestAsync(string requestId, CancellationToken cancellationToken);
    Task RecordOutcomeAsync(string requestId, TransactionStatus status, CancellationToken cancellationToken);
    Task<IdempotencyRecord?> ClaimTransactionAsync(string transactionId, string requestId, string payloadHash, CancellationToken cancellationToken);
    Task<TransactionStatus?> GetBufferedStatusAsync(string accountId, long sequence, CancellationToken cancellationToken);
    Task<TransactionRequest?> TakeBufferedRequestAsync(string accountId, long sequence, CancellationToken cancellationToken);
    Task BufferAsync(TransactionRequest request, string payloadHash, CancellationToken cancellationToken);
    Task<AccountLedger> GetLedgerAsync(string accountId, CancellationToken cancellationToken);
    Task SetStatusAsync(string transactionId, string requestId, string payloadHash, TransactionStatus status, int attemptCount, string? error, CancellationToken cancellationToken);
    Task RemoveBufferedAsync(string accountId, long sequence, CancellationToken cancellationToken);
    Task<IReadOnlyList<StalledTransaction>> GetStalledAsync(CancellationToken cancellationToken);
    Task<ProcessingSnapshot> GetSnapshotAsync(CancellationToken cancellationToken);
}
/// <summary>Decides whether a transaction is next, future, or stale for its account.</summary>
public interface IOrderingStrategy { SequenceDisposition Classify(long sequence, long lastProcessedSequence); }
/// <summary>Ordering decision for an incoming sequence.</summary>
public enum SequenceDisposition { Ready, Future, Stale }
/// <summary>Per-account contiguous monotonic sequence ordering.</summary>
public sealed class SequenceBufferingStrategy : IOrderingStrategy
{
    /// <inheritdoc />
    public SequenceDisposition Classify(long sequence, long lastProcessedSequence) => sequence == lastProcessedSequence + 1 ? SequenceDisposition.Ready : sequence > lastProcessedSequence + 1 ? SequenceDisposition.Future : SequenceDisposition.Stale;
}
/// <summary>Validates an incoming request before any lock or state mutation.</summary>
public interface IRequestValidator { void Validate(TransactionRequest request); }
/// <summary>Default request validation implementation.</summary>
public sealed class DefaultRequestValidator : IRequestValidator
{
    /// <inheritdoc />
    public void Validate(TransactionRequest request) => RequestValidator.Validate(request);
}
/// <summary>Transport and business idempotency check result.</summary>
public sealed record IdempotencyCheckResult(bool IsTransportDuplicate, IdempotencyRecord? ExistingRecord);
/// <summary>Performs atomic transport registration and business-key claims.</summary>
public interface IIdempotencyService
{
    /// <summary>Checks request replay and claims the business key for a new transaction.</summary>
    Task<IdempotencyCheckResult> CheckAsync(TransactionRequest request, string payloadHash, CancellationToken cancellationToken);
}
/// <summary>Default dual-key idempotency orchestrator.</summary>
public sealed class IdempotencyService(ITransactionStore store) : IIdempotencyService
{
    /// <inheritdoc />
    public async Task<IdempotencyCheckResult> CheckAsync(TransactionRequest request, string payloadHash, CancellationToken cancellationToken)
    {
        if (!await store.TryRegisterRequestAsync(request.RequestId, cancellationToken))
        {
            await store.RecordOutcomeAsync(request.RequestId, TransactionStatus.DUPLICATE, cancellationToken);
            return new IdempotencyCheckResult(true, null);
        }
        var existing = await store.ClaimTransactionAsync(request.TransactionId, request.RequestId, payloadHash, cancellationToken);
        return new IdempotencyCheckResult(false, existing);
    }
}
/// <summary>Provides configured initial sequence watermarks for newly observed accounts.</summary>
public interface ISequenceStartPolicy { long GetInitialSequence(string accountId); }
/// <summary>Provides bounded retry timing.</summary>
public interface IRetryPolicy { int MaxAttempts { get; } TimeSpan DelayForAttempt(int attempt); }
/// <summary>Structured processing totals and balances.</summary>
public sealed record ProcessingSnapshot(IReadOnlyDictionary<TransactionStatus, int> StatusCounts, IReadOnlyDictionary<string, decimal> Balances, IReadOnlyDictionary<string, int> AttemptsByTransaction, int DuplicateCount, int RetryCount, int ProcessedCount);

/// <summary>Validates request shape before any account lock is acquired.</summary>
public static class RequestValidator
{
    /// <summary>Throws a domain validation exception for malformed input.</summary>
    public static void Validate(TransactionRequest request)
    {
        if (string.IsNullOrWhiteSpace(request.TransactionId)) throw new ValidationException("TransactionId is required.");
        if (string.IsNullOrWhiteSpace(request.RequestId)) throw new ValidationException("RequestId is required.");
        if (string.IsNullOrWhiteSpace(request.AccountId)) throw new ValidationException("AccountId is required.");
        if (request.Amount <= 0) throw new ValidationException("Amount must be greater than zero.");
        if (request.SequenceNumber < 1) throw new ValidationException("SequenceNumber must be at least one.");
        if (request.Currency is null || request.Currency.Length != 3 || request.Currency.Any(c => c is < 'A' or > 'Z')) throw new ValidationException("Currency must be a three-letter uppercase ISO currency code.");
        if (!Enum.IsDefined(request.Type)) throw new ValidationException("Transaction type is invalid.");
    }
}

/// <summary>Canonical SHA-256 payload hashing used to detect business-key conflicts.</summary>
public static class PayloadHasher
{
    /// <summary>Hashes all immutable transaction fields except transport id and arrival time.</summary>
    public static string Hash(TransactionRequest r)
    {
        var canonical = string.Join("|", r.TransactionId, r.AccountId, r.Type, r.Amount.ToString(CultureInfo.InvariantCulture), r.Currency, r.SequenceNumber.ToString(CultureInfo.InvariantCulture));
        return Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(canonical)));
    }
}

/// <summary>Exponential bounded retry policy.</summary>
public sealed class ExponentialRetryPolicy(int maxAttempts = 3, TimeSpan? initialDelay = null) : IRetryPolicy
{
    private readonly TimeSpan _initialDelay = initialDelay ?? TimeSpan.FromMilliseconds(50);
    /// <inheritdoc />
    public int MaxAttempts { get; } = maxAttempts > 0 ? maxAttempts : throw new ArgumentOutOfRangeException(nameof(maxAttempts));
    /// <inheritdoc />
    public TimeSpan DelayForAttempt(int attempt) => TimeSpan.FromMilliseconds(_initialDelay.TotalMilliseconds * Math.Pow(2, Math.Max(0, attempt - 1)));
}

/// <summary>Default strict sequence policy with optional mid-stream anchors.</summary>
public sealed class SequenceStartPolicy(IReadOnlyDictionary<string, long>? watermarks = null) : ISequenceStartPolicy
{
    private readonly IReadOnlyDictionary<string, long> _watermarks = watermarks ?? new Dictionary<string, long>();
    /// <inheritdoc />
    public long GetInitialSequence(string accountId) => _watermarks.TryGetValue(accountId, out var watermark) ? watermark : 0;
}

/// <summary>Default processor: dual idempotency checks, sequence buffering, bounded retries, and replay drain.</summary>
public sealed class TransactionProcessor(ITransactionStore store, IRetryPolicy retryPolicy, IOrderingStrategy orderingStrategy, IRequestValidator requestValidator, IIdempotencyService idempotencyService) : ITransactionProcessor
{
    /// <inheritdoc />
    public async Task<TransactionStatus> ProcessAsync(TransactionRequest request, CancellationToken cancellationToken = default)
    {
        var hash = PayloadHasher.Hash(request);
        try { requestValidator.Validate(request); }
        catch (ValidationException)
        {
            await store.RecordOutcomeAsync(request.RequestId, TransactionStatus.FAILED, cancellationToken);
            return TransactionStatus.FAILED;
        }

        await using var accountLock = await store.LockAccountAsync(request.AccountId, cancellationToken);
        var idempotency = await idempotencyService.CheckAsync(request, hash, cancellationToken);
        if (idempotency.IsTransportDuplicate) return TransactionStatus.DUPLICATE;

        var existing = idempotency.ExistingRecord;
        if (existing is not null)
        {
            if (!StringComparer.Ordinal.Equals(existing.PayloadHash, hash))
            {
                await store.RecordOutcomeAsync(request.RequestId, TransactionStatus.FAILED, cancellationToken);
                return TransactionStatus.FAILED;
            }
            if (existing.Status == TransactionStatus.PROCESSED)
            {
                await store.RecordOutcomeAsync(request.RequestId, TransactionStatus.DUPLICATE, cancellationToken);
                return TransactionStatus.DUPLICATE;
            }
            if (existing.Status == TransactionStatus.PENDING_SEQUENCE)
            {
                await store.RecordOutcomeAsync(request.RequestId, TransactionStatus.PENDING_SEQUENCE, cancellationToken);
                return TransactionStatus.PENDING_SEQUENCE;
            }
            if (existing.Status == TransactionStatus.FAILED)
            {
                await store.RecordOutcomeAsync(request.RequestId, TransactionStatus.FAILED, cancellationToken);
                return TransactionStatus.FAILED;
            }
        }

        var ledger = await store.GetLedgerAsync(request.AccountId, cancellationToken);
        var disposition = orderingStrategy.Classify(request.SequenceNumber, ledger.LastProcessedSequence);
        if (disposition == SequenceDisposition.Stale)
        {
            await store.SetStatusAsync(request.TransactionId, request.RequestId, hash, TransactionStatus.FAILED, 0, "Stale sequence outside the processed watermark.", cancellationToken);
            return TransactionStatus.FAILED;
        }
        if (disposition == SequenceDisposition.Future)
        {
            try
            {
                await store.BufferAsync(request, hash, cancellationToken);
                return TransactionStatus.PENDING_SEQUENCE;
            }
            catch (SequenceConflictException ex)
            {
                await store.SetStatusAsync(request.TransactionId, request.RequestId, hash, TransactionStatus.FAILED, 0, ex.Message, cancellationToken);
                return TransactionStatus.FAILED;
            }
        }

        var result = await ProcessReadyAsync(request, hash, cancellationToken);
        if (result == TransactionStatus.PROCESSED) await DrainAsync(request.AccountId, cancellationToken);
        return result;
    }

    private async Task<TransactionStatus> ProcessReadyAsync(TransactionRequest request, string hash, CancellationToken cancellationToken)
    {
        var attempts = 0;
        while (attempts < retryPolicy.MaxAttempts)
        {
            attempts++;
            await store.SetStatusAsync(request.TransactionId, request.RequestId, hash, TransactionStatus.PROCESSING, attempts, null, cancellationToken);
            try
            {
                await store.CommitAsync(request, hash, DateTimeOffset.UtcNow, cancellationToken);
                return TransactionStatus.PROCESSED;
            }
            catch (TransientInfrastructureException ex)
            {
                if (attempts == retryPolicy.MaxAttempts)
                {
                    await store.SetStatusAsync(request.TransactionId, request.RequestId, hash, TransactionStatus.FAILED, attempts, ex.Message, cancellationToken);
                    return TransactionStatus.FAILED;
                }
                await store.SetStatusAsync(request.TransactionId, request.RequestId, hash, TransactionStatus.RETRY_PENDING, attempts, ex.Message, cancellationToken);
                await Task.Delay(retryPolicy.DelayForAttempt(attempts), cancellationToken);
            }
            catch (Exception ex) when (ex is ValidationException or InsufficientFundsDomainException)
            {
                await store.SetStatusAsync(request.TransactionId, request.RequestId, hash, TransactionStatus.FAILED, attempts, ex.Message, cancellationToken);
                return TransactionStatus.FAILED;
            }
        }
        return TransactionStatus.FAILED;
    }

    private async Task DrainAsync(string accountId, CancellationToken cancellationToken)
    {
        while (true)
        {
            var ledger = await store.GetLedgerAsync(accountId, cancellationToken);
            var next = ledger.LastProcessedSequence + 1;
            var bufferedStatus = await store.GetBufferedStatusAsync(accountId, next, cancellationToken);
            if (bufferedStatus is null) return;
            var request = await store.TakeBufferedRequestAsync(accountId, next, cancellationToken);
            if (request is null) return;
            await store.RemoveBufferedAsync(accountId, next, cancellationToken);
            var status = await ProcessReadyAsync(request, PayloadHasher.Hash(request), cancellationToken);
            if (status != TransactionStatus.PROCESSED) return;
        }
    }

    /// <inheritdoc />
    public Task<IReadOnlyList<StalledTransaction>> GetStalledAsync(CancellationToken cancellationToken = default) => store.GetStalledAsync(cancellationToken);
}

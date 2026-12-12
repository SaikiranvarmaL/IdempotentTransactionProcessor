using System.Collections.Concurrent;
using TransactionProcessor.Application;
using TransactionProcessor.Domain;

namespace TransactionProcessor.Infrastructure;

/// <summary>Thread-safe in-memory store with independent account locks and staged atomic commits.</summary>
public sealed class InMemoryTransactionStore(ISequenceStartPolicy sequencePolicy, ITransactionStateMachine? stateMachine = null) : ITransactionStore
{
    private readonly ITransactionStateMachine _stateMachine = stateMachine ?? new TransactionStateMachine();
    private readonly ConcurrentDictionary<string, SemaphoreSlim> _accountLocks = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, AccountLedger> _ledgers = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, IdempotencyRecord> _idempotency = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, byte> _requests = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, TransactionStatus> _outcomes = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<(string Account, long Sequence), (TransactionRequest Request, string Hash)> _buffer = new();
    private int _duplicateCount;
    private readonly List<TransactionRequest> _journal = [];
    private readonly object _journalGate = new();
    private readonly ConcurrentDictionary<string, int> _transientFaults = new(StringComparer.Ordinal);

    /// <summary>Injects a fixed number of transient failures for the specified business id.</summary>
    public void FailNextAttempts(string transactionId, int count) => _transientFaults[transactionId] = count;

    /// <inheritdoc />
    public async Task<IAsyncDisposable> LockAccountAsync(string accountId, CancellationToken cancellationToken)
    {
        var semaphore = _accountLocks.GetOrAdd(accountId, static _ => new SemaphoreSlim(1, 1));
        await semaphore.WaitAsync(cancellationToken);
        return new Releaser(semaphore);
    }
    /// <inheritdoc />
    public Task<bool> TryRegisterRequestAsync(string requestId, CancellationToken cancellationToken) => Task.FromResult(_requests.TryAdd(requestId, 0));
    /// <inheritdoc />
    public Task RecordOutcomeAsync(string requestId, TransactionStatus status, CancellationToken cancellationToken)
    {
        if (status == TransactionStatus.DUPLICATE)
        {
            Interlocked.Increment(ref _duplicateCount);
            _outcomes.TryAdd(requestId, status);
        }
        else
        {
            _outcomes[requestId] = status;
        }
        return Task.CompletedTask;
    }
    /// <inheritdoc />
    public Task<IdempotencyRecord?> ClaimTransactionAsync(string transactionId, string requestId, string payloadHash, CancellationToken cancellationToken)
    {
        var claimed = new IdempotencyRecord(transactionId, requestId, TransactionStatus.RECEIVED, null, payloadHash, 0, null);
        _idempotency.TryAdd(transactionId, claimed);
        return Task.FromResult(_idempotency.GetValueOrDefault(transactionId));
    }
    /// <inheritdoc />
    public Task<TransactionStatus?> GetBufferedStatusAsync(string accountId, long sequence, CancellationToken cancellationToken) => Task.FromResult(_buffer.ContainsKey((accountId, sequence)) ? TransactionStatus.PENDING_SEQUENCE : (TransactionStatus?)null);
    /// <inheritdoc />
    public Task<TransactionRequest?> TakeBufferedRequestAsync(string accountId, long sequence, CancellationToken cancellationToken) => Task.FromResult(_buffer.TryGetValue((accountId, sequence), out var item) ? item.Request : null);
    /// <inheritdoc />
    public Task BufferAsync(TransactionRequest request, string payloadHash, CancellationToken cancellationToken)
    {
        if (!_buffer.TryAdd((request.AccountId, request.SequenceNumber), (request, payloadHash)))
            throw new SequenceConflictException(request.AccountId, request.SequenceNumber);
        _idempotency.AddOrUpdate(request.TransactionId,
            _ => new IdempotencyRecord(request.TransactionId, request.RequestId, TransactionStatus.PENDING_SEQUENCE, null, payloadHash, 0, null),
            (_, old) => Transition(old, TransactionStatus.PENDING_SEQUENCE, 0, null));
        _outcomes[request.RequestId] = TransactionStatus.PENDING_SEQUENCE;
        return Task.CompletedTask;
    }
    /// <inheritdoc />
    public Task<AccountLedger> GetLedgerAsync(string accountId, CancellationToken cancellationToken) => Task.FromResult(_ledgers.GetOrAdd(accountId, id => new AccountLedger(id, lastProcessedSequence: sequencePolicy.GetInitialSequence(id))));

    /// <inheritdoc />
    public Task CommitAsync(TransactionRequest request, string payloadHash, DateTimeOffset processedAt, CancellationToken cancellationToken)
    {
        if (_transientFaults.TryGetValue(request.TransactionId, out var remaining) && remaining > 0)
        {
            _transientFaults[request.TransactionId] = remaining - 1;
            throw new TransientInfrastructureException($"Injected transient failure for {request.TransactionId}.");
        }

        var current = _ledgers.GetOrAdd(request.AccountId, id => new AccountLedger(id, lastProcessedSequence: sequencePolicy.GetInitialSequence(id)));
        var staged = new AccountLedger(current.AccountId, current.Balance, current.LastProcessedSequence, current.Version);
        staged.Apply(request);
        if (_idempotency.TryGetValue(request.TransactionId, out var currentRecord) && !_stateMachine.CanTransition(currentRecord.Status, TransactionStatus.PROCESSED))
            throw new InvalidOperationException($"Illegal transaction state transition {currentRecord.Status} -> {TransactionStatus.PROCESSED}.");

        _ledgers[request.AccountId] = staged;
        _idempotency[request.TransactionId] = new IdempotencyRecord(request.TransactionId, request.RequestId, TransactionStatus.PROCESSED, processedAt, payloadHash, GetAttemptCount(request.TransactionId), null);
        _outcomes[request.RequestId] = TransactionStatus.PROCESSED;
        lock (_journalGate) _journal.Add(request);
        return Task.CompletedTask;
    }

    private int GetAttemptCount(string transactionId) => _idempotency.TryGetValue(transactionId, out var record) ? record.AttemptCount : 1;

    /// <inheritdoc />
    public Task SetStatusAsync(string transactionId, string requestId, string payloadHash, TransactionStatus status, int attemptCount, string? error, CancellationToken cancellationToken)
    {
        _outcomes[requestId] = status;
        _idempotency.AddOrUpdate(transactionId,
            _ => new IdempotencyRecord(transactionId, requestId, status, null, payloadHash, attemptCount, error),
            (_, old) => Transition(old, status, attemptCount, error));
        return Task.CompletedTask;
    }

    private IdempotencyRecord Transition(IdempotencyRecord current, TransactionStatus next, int attemptCount, string? error)
    {
        if (!_stateMachine.CanTransition(current.Status, next))
            throw new InvalidOperationException($"Illegal transaction state transition {current.Status} -> {next}.");
        return current with { Status = next, AttemptCount = Math.Max(current.AttemptCount, attemptCount), LastError = error };
    }
    /// <inheritdoc />
    public Task RemoveBufferedAsync(string accountId, long sequence, CancellationToken cancellationToken)
    {
        _buffer.TryRemove((accountId, sequence), out _);
        return Task.CompletedTask;
    }
    /// <inheritdoc />
    public Task<IReadOnlyList<StalledTransaction>> GetStalledAsync(CancellationToken cancellationToken)
    {
        var stalled = _buffer.Select(pair => new StalledTransaction(pair.Key.Account, pair.Value.Request.TransactionId, pair.Key.Sequence, _ledgers.GetOrAdd(pair.Key.Account, id => new AccountLedger(id, lastProcessedSequence: sequencePolicy.GetInitialSequence(id))).LastProcessedSequence + 1)).OrderBy(x => x.AccountId).ThenBy(x => x.SequenceNumber).ToArray();
        return Task.FromResult<IReadOnlyList<StalledTransaction>>(stalled);
    }
    /// <inheritdoc />
    public Task<ProcessingSnapshot> GetSnapshotAsync(CancellationToken cancellationToken)
    {
        var counts = _outcomes.Values.GroupBy(x => x).ToDictionary(g => g.Key, g => g.Count());
        var duplicateCount = Volatile.Read(ref _duplicateCount);
        if (duplicateCount > 0) counts[TransactionStatus.DUPLICATE] = duplicateCount;
        var retries = _idempotency.Values.Sum(x => Math.Max(0, x.AttemptCount - 1));
        var processed = counts.GetValueOrDefault(TransactionStatus.PROCESSED);
        var attempts = _idempotency.ToDictionary(x => x.Key, x => x.Value.AttemptCount, StringComparer.Ordinal);
        return Task.FromResult(new ProcessingSnapshot(counts, _ledgers.ToDictionary(x => x.Key, x => x.Value.Balance), attempts, duplicateCount, retries, processed));
    }

    private sealed class Releaser(SemaphoreSlim semaphore) : IAsyncDisposable
    {
        public ValueTask DisposeAsync() { semaphore.Release(); return ValueTask.CompletedTask; }
    }
}

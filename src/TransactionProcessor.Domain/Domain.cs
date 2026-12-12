namespace TransactionProcessor.Domain;

/// <summary>Supported ledger mutations.</summary>
public enum TransactionType { CREDIT, DEBIT, REVERSAL }

/// <summary>Lifecycle state of an incoming transaction.</summary>
public enum TransactionStatus { RECEIVED, VALIDATED, PENDING_SEQUENCE, PROCESSING, PROCESSED, DUPLICATE, RETRY_PENDING, FAILED }

/// <summary>Defines legal state transitions for a transaction.</summary>
public interface ITransactionStateMachine
{
    /// <summary>Returns whether a lifecycle transition is permitted.</summary>
    bool CanTransition(TransactionStatus current, TransactionStatus next);
}

/// <summary>Deterministic transaction lifecycle transition rules.</summary>
public sealed class TransactionStateMachine : ITransactionStateMachine
{
    /// <inheritdoc />
    public bool CanTransition(TransactionStatus current, TransactionStatus next) => (current, next) switch
    {
        (TransactionStatus.RECEIVED, TransactionStatus.VALIDATED or TransactionStatus.PENDING_SEQUENCE or TransactionStatus.PROCESSING or TransactionStatus.FAILED) => true,
        (TransactionStatus.VALIDATED, TransactionStatus.PENDING_SEQUENCE or TransactionStatus.PROCESSING or TransactionStatus.FAILED) => true,
        (TransactionStatus.PENDING_SEQUENCE, TransactionStatus.PROCESSING or TransactionStatus.FAILED) => true,
        (TransactionStatus.PROCESSING, TransactionStatus.PROCESSED or TransactionStatus.RETRY_PENDING or TransactionStatus.FAILED) => true,
        (TransactionStatus.RETRY_PENDING, TransactionStatus.PROCESSING or TransactionStatus.FAILED) => true,
        _ => false
    };
}

/// <summary>Immutable transport request and financial instruction.</summary>
public sealed record TransactionRequest(string TransactionId, string RequestId, string AccountId, TransactionType Type, decimal Amount, string Currency, long SequenceNumber, DateTimeOffset EventTime);

/// <summary>Account balance and contiguous sequence watermark.</summary>
public sealed class AccountLedger
{
    /// <summary>Creates a ledger at a configured sequence watermark.</summary>
    public AccountLedger(string accountId, decimal balance = 0, long lastProcessedSequence = 0, long version = 0)
    {
        AccountId = accountId;
        Balance = balance;
        LastProcessedSequence = lastProcessedSequence;
        Version = version;
    }

    /// <summary>Account partition key.</summary>
    public string AccountId { get; }
    /// <summary>Current balance.</summary>
    public decimal Balance { get; private set; }
    /// <summary>Highest contiguous processed sequence.</summary>
    public long LastProcessedSequence { get; private set; }
    /// <summary>Monotonic version.</summary>
    public long Version { get; private set; }

    /// <summary>Applies a validated mutation and advances the watermark.</summary>
    public void Apply(TransactionRequest request)
    {
        if (request.Amount <= 0) throw new ValidationException("Amount must be greater than zero.");
        if (request.SequenceNumber != LastProcessedSequence + 1) throw new InvalidOperationException("Transaction sequence is not the next expected sequence.");
        var next = request.Type switch
        {
            TransactionType.CREDIT or TransactionType.REVERSAL => Balance + request.Amount,
            TransactionType.DEBIT => Balance - request.Amount,
            _ => throw new ValidationException("Unsupported transaction type.")
        };
        if (next < 0) throw new InsufficientFundsDomainException(request.AccountId);
        Balance = next;
        LastProcessedSequence = request.SequenceNumber;
        Version++;
    }
}

/// <summary>Idempotency metadata for a business transaction.</summary>
public sealed record IdempotencyRecord(string TransactionId, string FirstRequestId, TransactionStatus Status, DateTimeOffset? ProcessedAt, string PayloadHash, int AttemptCount, string? LastError);

/// <summary>Base class for non-retryable business processing errors.</summary>
public class ValidationException(string message) : Exception(message);
/// <summary>Raised when a debit exceeds the available balance.</summary>
public sealed class InsufficientFundsDomainException(string accountId) : Exception($"Insufficient funds for account {accountId}.");
/// <summary>Raised when a business id is reused with different transaction fields.</summary>
public sealed class IdempotencyConflictException(string transactionId) : Exception($"Transaction id {transactionId} was reused with a different payload.");
/// <summary>Raised when two business transactions claim the same account sequence.</summary>
public sealed class SequenceConflictException(string accountId, long sequence) : Exception($"Account {accountId} already has a transaction at sequence {sequence}.");
/// <summary>Raised for a simulated retryable infrastructure fault.</summary>
public sealed class TransientInfrastructureException(string message) : Exception(message);

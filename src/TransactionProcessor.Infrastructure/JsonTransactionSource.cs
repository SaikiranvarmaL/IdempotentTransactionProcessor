using System.Text.Json;
using System.Text.Json.Serialization;
using TransactionProcessor.Application;
using TransactionProcessor.Domain;

namespace TransactionProcessor.Infrastructure;

/// <summary>Loads a transaction batch from a JSON file with string enum values.</summary>
public sealed class JsonTransactionSource : ITransactionSource
{
    private static readonly JsonSerializerOptions Options = new()
    {
        PropertyNameCaseInsensitive = true,
        Converters = { new JsonStringEnumConverter() }
    };

    /// <inheritdoc />
    public async Task<IReadOnlyList<TransactionRequest>> ReadAsync(CancellationToken cancellationToken = default)
    {
        var path = Path.Combine(AppContext.BaseDirectory, "Data", "seed-transactions.json");
        await using var stream = File.OpenRead(path);
        var transactions = await JsonSerializer.DeserializeAsync<TransactionRequest[]>(stream, Options, cancellationToken);
        return transactions ?? throw new InvalidDataException($"Transaction batch at '{path}' was empty or invalid.");
    }
}

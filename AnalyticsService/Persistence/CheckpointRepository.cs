using System.Text;
using System.Text.Json;
using AnalyticsService.Domain;
using AnalyticsService.Options;
using Dapper;
using Microsoft.Extensions.Options;
using Npgsql;

namespace AnalyticsService.Persistence;

public sealed class CheckpointRepository : ICheckpointRepository
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    private readonly string _connectionString;

    public CheckpointRepository(IOptions<DatabaseOptions> options)
    {
        _connectionString = options.Value.ConnectionString;
    }

    public async Task<int> SaveCheckpointAsync(AnalyticsCheckpoint checkpoint, CancellationToken cancellationToken)
    {
        const string sql =
            """
            insert into analytics_checkpoint(created_at, version, payload)
            values (@CreatedAtUtc, @Version, CAST(@Payload AS jsonb));
            """;

        var payload = JsonSerializer.Serialize(checkpoint, JsonOptions);
        var payloadBytes = Encoding.UTF8.GetByteCount(payload);

        await using var connection = new NpgsqlConnection(_connectionString);
        await connection.ExecuteAsync(
            new CommandDefinition(
                sql,
                new
                {
                    checkpoint.CreatedAtUtc,
                    checkpoint.Version,
                    Payload = payload
                },
                cancellationToken: cancellationToken));

        return payloadBytes;
    }

    public async Task<AnalyticsCheckpoint?> GetLatestCheckpointAsync(CancellationToken cancellationToken)
    {
        const string sql =
            """
            select payload::text
            from analytics_checkpoint
            order by created_at desc, id desc
            limit 1;
            """;

        await using var connection = new NpgsqlConnection(_connectionString);

        var payload = await connection.QueryFirstOrDefaultAsync<string>(
            new CommandDefinition(sql, cancellationToken: cancellationToken));

        if (string.IsNullOrWhiteSpace(payload))
            return null;

        return JsonSerializer.Deserialize<AnalyticsCheckpoint>(payload, JsonOptions);
    }
}
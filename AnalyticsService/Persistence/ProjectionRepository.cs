using AnalyticsService.Domain;
using AnalyticsService.Options;
using Dapper;
using Microsoft.Extensions.Options;
using Npgsql;

namespace AnalyticsService.Persistence;

public sealed class ProjectionRepository : IProjectionRepository
{
    private readonly string _connectionString;

    public ProjectionRepository(IOptions<DatabaseOptions> options)
    {
        _connectionString = options.Value.ConnectionString;
    }

    public async Task SaveOrderStateAsync(OrderRuntimeState order, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(order);

        var safeProblems = order.Problems?.Where(p => p is not null).ToArray() ?? Array.Empty<OrderProblemRecord>();
        var safeViolations = order.SlaViolations?.Where(v => v is not null).ToArray() ?? Array.Empty<SlaViolationRecord>();

        const string upsertOrderSql =
            """
            insert into order_projection
            (
                order_id, customer_id, category, region, amount, current_status,
                created_at, reserved_at, inventory_failed_at, paid_at, completed_at,
                shipped_at, delivered_at, cancelled_at, returned_at, last_event_at
            )
            values
            (
                @OrderId, @CustomerId, @Category, @Region, @Amount, @CurrentStatus,
                @CreatedAtUtc, @ReservedAtUtc, @InventoryFailedAtUtc, @PaidAtUtc, @CompletedAtUtc,
                @ShippedAtUtc, @DeliveredAtUtc, @CancelledAtUtc, @ReturnedAtUtc, @LastEventAtUtc
            )
            on conflict (order_id) do update set
                customer_id = excluded.customer_id,
                category = excluded.category,
                region = excluded.region,
                amount = excluded.amount,
                current_status = excluded.current_status,
                created_at = excluded.created_at,
                reserved_at = excluded.reserved_at,
                inventory_failed_at = excluded.inventory_failed_at,
                paid_at = excluded.paid_at,
                completed_at = excluded.completed_at,
                shipped_at = excluded.shipped_at,
                delivered_at = excluded.delivered_at,
                cancelled_at = excluded.cancelled_at,
                returned_at = excluded.returned_at,
                last_event_at = excluded.last_event_at;
            """;

        const string deleteProblemsSql =
            "delete from order_problem where order_id = @OrderId;";

        const string insertProblemSql =
            """
            insert into order_problem
            (order_id, problem_type, severity, description, detected_at)
            values
            (@OrderId, @ProblemType, @Severity, @Description, @DetectedAtUtc);
            """;

        const string insertSlaSql =
            """
            insert into sla_violation
            (
                order_id,
                stage,
                expected_threshold_seconds,
                actual_duration_seconds,
                exceeded_by_seconds,
                detected_at,
                category,
                region,
                severity
            )
            values
            (
                @OrderId,
                @Stage,
                @ExpectedThresholdSeconds,
                @ActualDurationSeconds,
                @ExceededBySeconds,
                @DetectedAtUtc,
                @Category,
                @Region,
                @Severity
            )
            on conflict (order_id, stage) do nothing;
            """;

        await using var connection = CreateConnection();
        await connection.OpenAsync(cancellationToken);
        await using var tx = await connection.BeginTransactionAsync(cancellationToken);

        await connection.ExecuteAsync(
            new CommandDefinition(
                upsertOrderSql,
                new
                {
                    order.OrderId,
                    order.CustomerId,
                    order.Category,
                    order.Region,
                    order.Amount,
                    CurrentStatus = order.CurrentStatus.ToString(),
                    order.CreatedAtUtc,
                    order.ReservedAtUtc,
                    order.InventoryFailedAtUtc,
                    order.PaidAtUtc,
                    order.CompletedAtUtc,
                    order.ShippedAtUtc,
                    order.DeliveredAtUtc,
                    order.CancelledAtUtc,
                    order.ReturnedAtUtc,
                    order.LastEventAtUtc
                },
                transaction: tx,
                cancellationToken: cancellationToken));

        await connection.ExecuteAsync(
            new CommandDefinition(
                deleteProblemsSql,
                new { order.OrderId },
                transaction: tx,
                cancellationToken: cancellationToken));

        if (safeProblems.Length != 0)
        {
            var problemRows = safeProblems.Select(problem => new
            {
                problem.OrderId,
                ProblemType = problem.ProblemType.ToString(),
                Severity = problem.Severity.ToString(),
                problem.Description,
                problem.DetectedAtUtc
            });

            await connection.ExecuteAsync(
                new CommandDefinition(
                    insertProblemSql,
                    problemRows,
                    transaction: tx,
                    cancellationToken: cancellationToken));
        }

        if (safeViolations.Length != 0)
        {
            var slaRows = safeViolations.Select(v => new
            {
                v.OrderId,
                Stage = v.Stage.ToString(),
                v.ExpectedThresholdSeconds,
                v.ActualDurationSeconds,
                v.ExceededBySeconds,
                v.DetectedAtUtc,
                v.Category,
                v.Region,
                Severity = v.Severity.ToString()
            });

            await connection.ExecuteAsync(
                new CommandDefinition(
                    insertSlaSql,
                    slaRows,
                    transaction: tx,
                    cancellationToken: cancellationToken));
        }

        await tx.CommitAsync(cancellationToken);
    }

    public async Task InsertMetricsSnapshotAsync(MetricsSnapshot snapshot, CancellationToken cancellationToken)
    {
        const string sql =
            """
            insert into metrics_snapshot
            (
                snapshot_time,

                total_processed_events,
                active_orders,
                finished_orders,

                total_created,
                total_reserved,
                total_inventory_failed,
                total_paid,
                total_completed,
                total_shipped,
                total_delivered,
                total_cancelled,
                total_returned,

                orders_with_problem,
                sla_violations_total,

                sum_create_to_reserve_seconds,
                count_create_to_reserve,
                avg_create_to_reserve_seconds,

                sum_reserve_to_pay_seconds,
                count_reserve_to_pay,
                avg_reserve_to_pay_seconds,

                sum_pay_to_complete_seconds,
                count_pay_to_complete,
                avg_pay_to_complete_seconds,

                sum_complete_to_ship_seconds,
                count_complete_to_ship,
                avg_complete_to_ship_seconds,

                sum_ship_to_deliver_seconds,
                count_ship_to_deliver,
                avg_ship_to_deliver_seconds
            )
            values
            (
                @SnapshotTimeUtc,

                @TotalProcessedEvents,
                @ActiveOrders,
                @FinishedOrders,

                @TotalCreated,
                @TotalReserved,
                @TotalInventoryFailed,
                @TotalPaid,
                @TotalCompleted,
                @TotalShipped,
                @TotalDelivered,
                @TotalCancelled,
                @TotalReturned,

                @OrdersWithProblem,
                @SlaViolationsTotal,

                @SumCreateToReserveSeconds,
                @CountCreateToReserve,
                @AvgCreateToReserveSeconds,

                @SumReserveToPaySeconds,
                @CountReserveToPay,
                @AvgReserveToPaySeconds,

                @SumPayToCompleteSeconds,
                @CountPayToComplete,
                @AvgPayToCompleteSeconds,

                @SumCompleteToShipSeconds,
                @CountCompleteToShip,
                @AvgCompleteToShipSeconds,

                @SumShipToDeliverSeconds,
                @CountShipToDeliver,
                @AvgShipToDeliverSeconds
            );
            """;

        await using var connection = CreateConnection();
        await connection.ExecuteAsync(
            new CommandDefinition(sql, snapshot, cancellationToken: cancellationToken));
    }

    private NpgsqlConnection CreateConnection() => new(_connectionString);
}
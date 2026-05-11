using System.Diagnostics;
using System.Text.Json;
using AnalyticsService.Kafka;
using AnalyticsService.Options;
using AnalyticsService.Persistence;
using AnalyticsService.Services;
using AnalyticsService.State;
using Contracts;
using Microsoft.Extensions.Options;
using Prometheus;

namespace AnalyticsService;

public sealed class Worker : BackgroundService
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    private readonly KafkaOptions _kafkaOptions;
    private readonly OrderLifecycleProcessor _processor;
    private readonly ProjectionWriterService _projectionWriter;
    private readonly AnalyticsSnapshotPrinter _printer;
    private readonly CheckpointRecoveryService _recoveryService;
    private readonly OffsetTracker _offsetTracker;
    private readonly ILogger<Worker> _logger;
    private readonly PrometheusMetrics _prometheusMetrics;
    private readonly CheckpointCoordinator _checkpointCoordinator;

    public Worker(
        IOptions<KafkaOptions> kafkaOptions,
        OrderLifecycleProcessor processor,
        ProjectionWriterService projectionWriter,
        AnalyticsSnapshotPrinter printer,
        CheckpointRecoveryService recoveryService,
        OffsetTracker offsetTracker,
        ILogger<Worker> logger,
        PrometheusMetrics prometheusMetrics,
        CheckpointCoordinator checkpointCoordinator)
    {
        _kafkaOptions = kafkaOptions.Value;
        _processor = processor;
        _projectionWriter = projectionWriter;
        _printer = printer;
        _recoveryService = recoveryService;
        _offsetTracker = offsetTracker;
        _logger = logger;
        _prometheusMetrics = prometheusMetrics;
        _checkpointCoordinator = checkpointCoordinator;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var consumer = KafkaConsumerFactory.Create(_kafkaOptions);
        consumer.Subscribe(_kafkaOptions.Topics);

        _logger.LogInformation(
            "AnalyticsService started. Topics: {Topics}",
            string.Join(", ", _kafkaOptions.Topics));

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await _recoveryService.RunStartupRecoveryAsync(consumer, stoppingToken);

                _logger.LogInformation(
                    "Startup recovery completed. Entering live Kafka consumption loop.");

                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Startup recovery failed. Retrying in 5 seconds...");
                await Task.Delay(TimeSpan.FromSeconds(5), stoppingToken);
            }
        }

// Критично важливо для Kubernetes probes:
// даємо ASP.NET Core-хосту завершити старт і підняти HTTP endpoint-и.
        await Task.Yield();

        var lastPrintUtc = DateTimeOffset.UtcNow;

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var consumeResult = consumer.Consume(TimeSpan.FromMilliseconds(500));
                if (consumeResult is null)
                {
                    PrintIfNeeded(ref lastPrintUtc);

                    // Не дозволяємо BackgroundService монополізувати потік,
                    // особливо в режимі None, коли recovery завершується миттєво.
                    await Task.Delay(50, stoppingToken);

                    continue;
                }

                var orderEvent = JsonSerializer.Deserialize<OrderEvent>(consumeResult.Message.Value, JsonOptions);
                if (orderEvent is null)
                {
                    _logger.LogWarning(
                        "Received null/invalid event at topic {Topic}, offset {Offset}",
                        consumeResult.Topic,
                        consumeResult.Offset.Value);
                    continue;
                }

                ProcessResult result;

                using (_prometheusMetrics.EventProcessingDurationSeconds.NewTimer())
                {
                    result = _checkpointCoordinator.Execute(() =>
                    {
                        var processed = _processor.Process(orderEvent);
                        _offsetTracker.MarkProcessed(consumeResult.TopicPartitionOffset);
                        return processed;
                    });
                }

                _prometheusMetrics.KafkaEventsProcessed.Inc();
                IncrementEventMetric(orderEvent.EventType);

                if (result.Order is not null)
                {
                    var sw = Stopwatch.StartNew();
                    await _projectionWriter.PersistOrderAsync(result.Order, stoppingToken);
                    sw.Stop();

                    _prometheusMetrics.DbPersistDurationSeconds.Observe(sw.Elapsed.TotalSeconds);

                    foreach (var violation in result.AddedSlaViolations)
                    {
                        _prometheusMetrics.SlaViolations
                            .WithLabels(violation.Stage.ToString(), violation.Severity.ToString())
                            .Inc();
                    }
                }

                consumer.Commit(consumeResult);

                _logger.LogInformation(
                    "Processed live event. Topic={Topic}, Partition={Partition}, Offset={Offset}, Type={Type}, OrderId={OrderId}",
                    consumeResult.Topic,
                    consumeResult.Partition.Value,
                    consumeResult.Offset.Value,
                    orderEvent.EventType,
                    orderEvent.OrderId);

                PrintIfNeeded(ref lastPrintUtc);
                await Task.Yield();
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Unexpected error in AnalyticsService");
            }
        }

        consumer.Close();
    }

    private void IncrementEventMetric(OrderEventType eventType)
    {
        switch (eventType)
        {
            case OrderEventType.OrderCreated:
                _prometheusMetrics.OrdersCreated.Inc();
                break;
            case OrderEventType.InventoryReserved:
                _prometheusMetrics.OrdersReserved.Inc();
                break;
            case OrderEventType.InventoryReservationFailed:
                _prometheusMetrics.OrdersInventoryFailed.Inc();
                break;
            case OrderEventType.PaymentConfirmed:
                _prometheusMetrics.OrdersPaid.Inc();
                break;
            case OrderEventType.OrderCompleted:
                _prometheusMetrics.OrdersCompleted.Inc();
                break;
            case OrderEventType.OrderShipped:
                _prometheusMetrics.OrdersShipped.Inc();
                break;
            case OrderEventType.OrderDelivered:
                _prometheusMetrics.OrdersDelivered.Inc();
                break;
            case OrderEventType.OrderCancelled:
                _prometheusMetrics.OrdersCancelled.Inc();
                break;
            case OrderEventType.OrderReturned:
                _prometheusMetrics.OrdersReturned.Inc();
                break;
        }
    }

    private void PrintIfNeeded(ref DateTimeOffset lastPrintUtc)
    {
        if ((DateTimeOffset.UtcNow - lastPrintUtc).TotalSeconds >= 10)
        {
            _printer.Print();
            lastPrintUtc = DateTimeOffset.UtcNow;
        }
    }
}
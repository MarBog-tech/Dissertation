using System.Text.Json;
using Confluent.Kafka;

namespace OrderEventGenerator;

public static class Program
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web)
    {
        WriteIndented = false
    };

    private static readonly string[] RequiredTopics =
    [
        "orders.created",
        "orders.inventory.reserved",
        "orders.inventory.failed",
        "orders.inventory.released",
        "orders.paid",
        "orders.payment.refund.initiated",
        "orders.payment.refunded",
        "orders.completed",
        "orders.shipped",
        "orders.delivered",
        "orders.cancelled",
        "orders.returned"
    ];

    public static async Task Main()
    {
        using var cts = new CancellationTokenSource();

        Console.CancelKeyPress += (_, e) =>
        {
            e.Cancel = true;
            cts.Cancel();
        };

        var options = LoadOptions();
        ValidateOptions(options);

        Console.WriteLine("Generator configuration:");
        Console.WriteLine($"  KafkaBootstrapServers={options.KafkaBootstrapServers}");
        Console.WriteLine($"  TotalOrders={options.TotalOrders}");
        Console.WriteLine($"  MinDelayMsBetweenEvents={options.MinDelayMsBetweenEvents}");
        Console.WriteLine($"  MaxDelayMsBetweenEvents={options.MaxDelayMsBetweenEvents}");
        Console.WriteLine($"  MinDelayMsBetweenOrders={options.MinDelayMsBetweenOrders}");
        Console.WriteLine($"  MaxDelayMsBetweenOrders={options.MaxDelayMsBetweenOrders}");
        Console.WriteLine($"  StartupDelayMs={options.StartupDelayMs}");
        Console.WriteLine($"  KafkaReadyTimeoutSeconds={options.KafkaReadyTimeoutSeconds}");
        Console.WriteLine($"  KafkaReadyRetryDelayMs={options.KafkaReadyRetryDelayMs}");
        Console.WriteLine($"  RandomSeed={(options.RandomSeed.HasValue ? options.RandomSeed.Value : -1)}");
        Console.WriteLine($"  MinAmountCents={options.MinAmountCents}");
        Console.WriteLine($"  MaxAmountCents={options.MaxAmountCents}");

        if (options.StartupDelayMs > 0)
        {
            Console.WriteLine($"Waiting startup delay: {options.StartupDelayMs} ms");
            await Task.Delay(options.StartupDelayMs, cts.Token);
        }

        var producerConfig = new ProducerConfig
        {
            BootstrapServers = options.KafkaBootstrapServers,
            Acks = Acks.All,
            EnableIdempotence = true,
            MessageSendMaxRetries = 10,
            RetryBackoffMs = 500,
            SocketTimeoutMs = 30000,
            RequestTimeoutMs = 30000
        };

        var adminConfig = new AdminClientConfig
        {
            BootstrapServers = options.KafkaBootstrapServers,
            SocketTimeoutMs = 30000
        };

        using var producer = new ProducerBuilder<string, string>(producerConfig).Build();

        await WaitForKafkaReadyAsync(adminConfig, options, cts.Token);
        var transportRandom = options.RandomSeed.HasValue
            ? new Random(options.RandomSeed.Value + 100000)
            : Random.Shared;

        var scenarioFactory = new OrderScenarioFactory(options);

        var totalEventsSent = 0;
        
        for (var i = 1; i <= options.TotalOrders; i++)
        {
            cts.Token.ThrowIfCancellationRequested();

            var scenario = scenarioFactory.CreateScenario(DateTimeOffset.UtcNow);

            Console.WriteLine(
                $"Order #{i}: {scenario.OrderId} | Scenario={scenario.ScenarioType} | Amount={scenario.Amount:F2} | Category={scenario.Category} | Region={scenario.Region}");

            foreach (var orderEvent in scenario.Events)
            {
                cts.Token.ThrowIfCancellationRequested();

                var topic = KafkaTopicResolver.Resolve(orderEvent.EventType);

                var eventToSend = orderEvent with
                {
                    ProducedAtUtc = DateTimeOffset.UtcNow
                };

                var payload = JsonSerializer.Serialize(eventToSend, JsonOptions);

                try
                {
                    var result = await producer.ProduceAsync(
                        topic,
                        new Message<string, string>
                        {
                            Key = eventToSend.OrderId.ToString(),
                            Value = payload
                        },
                        cts.Token);

                    totalEventsSent++;

                    Console.WriteLine(
                        $"  -> Topic={topic} | Type={eventToSend.EventType} | OrderId={eventToSend.OrderId} | OccurredAt={eventToSend.OccurredAtUtc:O} | ProducedAt={eventToSend.ProducedAtUtc:O} | Partition={result.Partition.Value} | Offset={result.Offset.Value}");
                }
                catch (ProduceException<string, string> ex)
                {
                    Console.Error.WriteLine(
                        $"Kafka delivery error. Topic={topic}, OrderId={eventToSend.OrderId}, Reason={ex.Error.Reason}");
                    throw;
                }

                var eventDelayMs = transportRandom.Next(
                    options.MinDelayMsBetweenEvents,
                    options.MaxDelayMsBetweenEvents + 1);

                await Task.Delay(eventDelayMs, cts.Token);
            }

            var orderDelayMs = transportRandom.Next(
                options.MinDelayMsBetweenOrders,
                options.MaxDelayMsBetweenOrders + 1);

            await Task.Delay(orderDelayMs, cts.Token);
        }

        producer.Flush(TimeSpan.FromSeconds(15));

        Console.WriteLine($"Finished. Orders={options.TotalOrders}, Events={totalEventsSent}");
    }

    private static async Task WaitForKafkaReadyAsync(
        AdminClientConfig adminConfig,
        GeneratorOptions options,
        CancellationToken cancellationToken)
    {
        var deadline = DateTimeOffset.UtcNow.AddSeconds(options.KafkaReadyTimeoutSeconds);

        while (DateTimeOffset.UtcNow < deadline)
        {
            cancellationToken.ThrowIfCancellationRequested();

            try
            {
                using var adminClient = new AdminClientBuilder(adminConfig).Build();
                var metadata = adminClient.GetMetadata(TimeSpan.FromSeconds(10));

                var availableTopics = metadata.Topics
                    .Where(t => t.Error.Code == ErrorCode.NoError)
                    .Select(t => t.Topic)
                    .ToHashSet(StringComparer.Ordinal);

                var missingTopics = RequiredTopics
                    .Where(t => !availableTopics.Contains(t))
                    .ToArray();

                if (missingTopics.Length == 0)
                {
                    Console.WriteLine("Kafka is ready. All required topics are available.");
                    return;
                }

                Console.WriteLine(
                    $"Kafka is reachable, but some topics are still missing: {string.Join(", ", missingTopics)}");
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Kafka readiness check failed: {ex.Message}");
            }

            await Task.Delay(options.KafkaReadyRetryDelayMs, cancellationToken);
        }

        throw new TimeoutException(
            $"Kafka was not ready within {options.KafkaReadyTimeoutSeconds} seconds.");
    }

    private static GeneratorOptions LoadOptions()
    {
        return new GeneratorOptions
        {
            KafkaBootstrapServers = Environment.GetEnvironmentVariable("KAFKA_BOOTSTRAP_SERVERS") ?? "localhost:9092",
            TotalOrders = ReadInt("TOTAL_ORDERS", 80),
            MinDelayMsBetweenEvents = ReadInt("GENERATOR_MIN_DELAY_MS_BETWEEN_EVENTS", 150),
            MaxDelayMsBetweenEvents = ReadInt("GENERATOR_MAX_DELAY_MS_BETWEEN_EVENTS", 400),
            MinDelayMsBetweenOrders = ReadInt("GENERATOR_MIN_DELAY_MS_BETWEEN_ORDERS", 300),
            MaxDelayMsBetweenOrders = ReadInt("GENERATOR_MAX_DELAY_MS_BETWEEN_ORDERS", 1500),
            StartupDelayMs = ReadInt("GENERATOR_STARTUP_DELAY_MS", 10000),
            KafkaReadyTimeoutSeconds = ReadInt("GENERATOR_KAFKA_READY_TIMEOUT_SECONDS", 30),
            KafkaReadyRetryDelayMs = ReadInt("GENERATOR_KAFKA_READY_RETRY_DELAY_MS", 1000),
            RandomSeed = ReadNullableInt("GENERATOR_RANDOM_SEED"),
            MinAmountCents = ReadInt("GENERATOR_MIN_AMOUNT_CENTS", 1000),
            MaxAmountCents = ReadInt("GENERATOR_MAX_AMOUNT_CENTS", 50000)
        };
    }

    private static int ReadInt(string name, int fallback)
        => int.TryParse(Environment.GetEnvironmentVariable(name), out var value) ? value : fallback;

    private static int? ReadNullableInt(string name)
        => int.TryParse(Environment.GetEnvironmentVariable(name), out var value) ? value : null;

    private static void ValidateOptions(GeneratorOptions options)
    {
        if (string.IsNullOrWhiteSpace(options.KafkaBootstrapServers))
            throw new ArgumentException("Kafka bootstrap servers must be specified.");

        if (options.TotalOrders <= 0)
            throw new ArgumentOutOfRangeException(nameof(options.TotalOrders));

        if (options.MinDelayMsBetweenEvents < 0 || options.MaxDelayMsBetweenEvents < options.MinDelayMsBetweenEvents)
            throw new ArgumentException("Invalid event delay range.");

        
        
        if (options.MinDelayMsBetweenOrders < 0 || options.MaxDelayMsBetweenOrders < options.MinDelayMsBetweenOrders)
            throw new ArgumentException("Invalid order delay range.");

        if (options.StartupDelayMs < 0)
            throw new ArgumentException("Invalid startup delay.");

        if (options.KafkaReadyTimeoutSeconds <= 0)
            throw new ArgumentException("Kafka ready timeout must be positive.");

        if (options.KafkaReadyRetryDelayMs <= 0)
            throw new ArgumentException("Kafka ready retry delay must be positive.");

        if (options.MinAmountCents <= 0 || options.MaxAmountCents < options.MinAmountCents)
            throw new ArgumentException("Invalid amount range.");
    }
}
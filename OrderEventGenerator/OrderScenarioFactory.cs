using Contracts;

namespace OrderEventGenerator;

public sealed class OrderScenarioFactory
{
    private static readonly string[] Categories =
    [
        "Electronics", "Books", "Clothing", "Home", "Sports", "Beauty", "Toys"
    ];

    private static readonly string[] Regions =
    [
        "Kyiv", "Lviv", "Odesa", "Dnipro", "Kharkiv", "Vinnytsia", "Poltava"
    ];

    private readonly Random _random;
    private readonly GeneratorOptions _options;

    public OrderScenarioFactory(GeneratorOptions options)
    {
        _options = options;
        _random = options.RandomSeed.HasValue
            ? new Random(options.RandomSeed.Value)
            : Random.Shared;
    }

    public OrderScenarioPlan CreateScenario(DateTimeOffset baseTimeUtc)
    {
        var orderId = Guid.NewGuid();
        var customerId = BuildCustomerId();
        var category = Pick(Categories);
        var region = Pick(Regions);
        var amount = GenerateAmount();
        var scenarioType = PickScenarioType();

        var events = BuildEvents(
            orderId,
            customerId,
            category,
            region,
            amount,
            baseTimeUtc,
            scenarioType);

        ValidateScenario(events);

        return new OrderScenarioPlan
        {
            OrderId = orderId,
            CustomerId = customerId,
            Category = category,
            Region = region,
            Amount = amount,
            ScenarioType = scenarioType,
            Events = events
        };
    }

    private OrderScenarioType PickScenarioType()
    {
        var value = _random.NextDouble();

        if (value < 0.50) return OrderScenarioType.DeliveredSuccessfully;
        if (value < 0.65) return OrderScenarioType.ReservationFailedCancelled;
        if (value < 0.78) return OrderScenarioType.CancelledAfterReservation;
        if (value < 0.90) return OrderScenarioType.CancelledAfterPayment;
        return OrderScenarioType.ReturnedAfterDelivery;
    }

    private IReadOnlyList<OrderEvent> BuildEvents(
        Guid orderId,
        string customerId,
        string category,
        string region,
        decimal amount,
        DateTimeOffset baseTimeUtc,
        OrderScenarioType scenarioType)
    {
        var createdAt = baseTimeUtc;

        var reserveDelay = RandomSeconds(2, 9);
        var reserveFailDelay = RandomSeconds(3, 12);
        var payDelay = RandomSeconds(4, 18);
        var completeDelay = RandomSeconds(5, 22);
        var shipDelay = RandomSeconds(4, 20);
        var deliverDelay = RandomSeconds(8, 35);
        var cancelAfterReserveDelay = RandomSeconds(3, 14);
        var cancelAfterPayDelay = RandomSeconds(4, 16);
        var refundDelay = RandomSeconds(3, 10);
        var returnDelay = RandomSeconds(10, 40);

        var reservedAt = createdAt.AddSeconds(reserveDelay);
        var reservationFailedAt = createdAt.AddSeconds(reserveFailDelay);
        var paidAt = reservedAt.AddSeconds(payDelay);
        var completedAt = paidAt.AddSeconds(completeDelay);
        var shippedAt = completedAt.AddSeconds(shipDelay);
        var deliveredAt = shippedAt.AddSeconds(deliverDelay);
        var cancelledAfterReservationAt = reservedAt.AddSeconds(cancelAfterReserveDelay);
        var cancelledAfterPaymentAt = paidAt.AddSeconds(cancelAfterPayDelay);
        var refundCompletedAt = cancelledAfterPaymentAt.AddSeconds(refundDelay);
        var returnedAt = deliveredAt.AddSeconds(returnDelay);
        var returnedToStockAt = returnedAt.AddSeconds(RandomSeconds(2, 8));

        var result = new List<OrderEvent>
        {
            CreateEvent(
                orderId, customerId, category, region, amount,
                createdAt, OrderEventType.OrderCreated,
                PaymentStatus.Pending, InventoryStatus.Pending, DeliveryStatus.NotStarted)
        };

        switch (scenarioType)
        {
            case OrderScenarioType.DeliveredSuccessfully:
                result.Add(CreateEvent(
                    orderId, customerId, category, region, amount,
                    reservedAt, OrderEventType.InventoryReserved,
                    PaymentStatus.Pending, InventoryStatus.Reserved, DeliveryStatus.NotStarted));

                result.Add(CreateEvent(
                    orderId, customerId, category, region, amount,
                    paidAt, OrderEventType.PaymentConfirmed,
                    PaymentStatus.Paid, InventoryStatus.Reserved, DeliveryStatus.NotStarted));

                result.Add(CreateEvent(
                    orderId, customerId, category, region, amount,
                    completedAt, OrderEventType.OrderCompleted,
                    PaymentStatus.Paid, InventoryStatus.Reserved, DeliveryStatus.Prepared));

                result.Add(CreateEvent(
                    orderId, customerId, category, region, amount,
                    shippedAt, OrderEventType.OrderShipped,
                    PaymentStatus.Paid, InventoryStatus.Reserved, DeliveryStatus.Shipped));

                result.Add(CreateEvent(
                    orderId, customerId, category, region, amount,
                    deliveredAt, OrderEventType.OrderDelivered,
                    PaymentStatus.Paid, InventoryStatus.Reserved, DeliveryStatus.Delivered));
                break;

            case OrderScenarioType.ReservationFailedCancelled:
                result.Add(CreateEvent(
                    orderId, customerId, category, region, amount,
                    reservationFailedAt, OrderEventType.InventoryReservationFailed,
                    PaymentStatus.Pending, InventoryStatus.Failed, DeliveryStatus.NotStarted));

                result.Add(CreateEvent(
                    orderId, customerId, category, region, amount,
                    reservationFailedAt.AddSeconds(RandomSeconds(1, 4)), OrderEventType.OrderCancelled,
                    PaymentStatus.Cancelled, InventoryStatus.Failed, DeliveryStatus.Cancelled));
                break;

            case OrderScenarioType.CancelledAfterReservation:
                result.Add(CreateEvent(
                    orderId, customerId, category, region, amount,
                    reservedAt, OrderEventType.InventoryReserved,
                    PaymentStatus.Pending, InventoryStatus.Reserved, DeliveryStatus.NotStarted));

                result.Add(CreateEvent(
                    orderId, customerId, category, region, amount,
                    cancelledAfterReservationAt, OrderEventType.InventoryReleased,
                    PaymentStatus.Pending, InventoryStatus.Released, DeliveryStatus.NotStarted));

                result.Add(CreateEvent(
                    orderId, customerId, category, region, amount,
                    cancelledAfterReservationAt.AddSeconds(1), OrderEventType.OrderCancelled,
                    PaymentStatus.Cancelled, InventoryStatus.Released, DeliveryStatus.Cancelled));
                break;

            case OrderScenarioType.CancelledAfterPayment:
                result.Add(CreateEvent(
                    orderId, customerId, category, region, amount,
                    reservedAt, OrderEventType.InventoryReserved,
                    PaymentStatus.Pending, InventoryStatus.Reserved, DeliveryStatus.NotStarted));

                result.Add(CreateEvent(
                    orderId, customerId, category, region, amount,
                    paidAt, OrderEventType.PaymentConfirmed,
                    PaymentStatus.Paid, InventoryStatus.Reserved, DeliveryStatus.NotStarted));

                result.Add(CreateEvent(
                    orderId, customerId, category, region, amount,
                    cancelledAfterPaymentAt, OrderEventType.PaymentRefundInitiated,
                    PaymentStatus.RefundPending, InventoryStatus.Reserved, DeliveryStatus.NotStarted));

                result.Add(CreateEvent(
                    orderId, customerId, category, region, amount,
                    cancelledAfterPaymentAt.AddSeconds(1), OrderEventType.InventoryReleased,
                    PaymentStatus.RefundPending, InventoryStatus.Released, DeliveryStatus.NotStarted));

                result.Add(CreateEvent(
                    orderId, customerId, category, region, amount,
                    refundCompletedAt, OrderEventType.PaymentRefunded,
                    PaymentStatus.Refunded, InventoryStatus.Released, DeliveryStatus.NotStarted));

                result.Add(CreateEvent(
                    orderId, customerId, category, region, amount,
                    refundCompletedAt.AddSeconds(1), OrderEventType.OrderCancelled,
                    PaymentStatus.Refunded, InventoryStatus.Released, DeliveryStatus.Cancelled));
                break;

            case OrderScenarioType.ReturnedAfterDelivery:
                result.Add(CreateEvent(
                    orderId, customerId, category, region, amount,
                    reservedAt, OrderEventType.InventoryReserved,
                    PaymentStatus.Pending, InventoryStatus.Reserved, DeliveryStatus.NotStarted));

                result.Add(CreateEvent(
                    orderId, customerId, category, region, amount,
                    paidAt, OrderEventType.PaymentConfirmed,
                    PaymentStatus.Paid, InventoryStatus.Reserved, DeliveryStatus.NotStarted));

                result.Add(CreateEvent(
                    orderId, customerId, category, region, amount,
                    completedAt, OrderEventType.OrderCompleted,
                    PaymentStatus.Paid, InventoryStatus.Reserved, DeliveryStatus.Prepared));

                result.Add(CreateEvent(
                    orderId, customerId, category, region, amount,
                    shippedAt, OrderEventType.OrderShipped,
                    PaymentStatus.Paid, InventoryStatus.Reserved, DeliveryStatus.Shipped));

                result.Add(CreateEvent(
                    orderId, customerId, category, region, amount,
                    deliveredAt, OrderEventType.OrderDelivered,
                    PaymentStatus.Paid, InventoryStatus.Reserved, DeliveryStatus.Delivered));

                result.Add(CreateEvent(
                    orderId, customerId, category, region, amount,
                    returnedAt, OrderEventType.OrderReturned,
                    PaymentStatus.RefundPending, InventoryStatus.Reserved, DeliveryStatus.Returned));

                result.Add(CreateEvent(
                    orderId, customerId, category, region, amount,
                    returnedToStockAt, OrderEventType.PaymentRefunded,
                    PaymentStatus.Refunded, InventoryStatus.ReturnedToStock, DeliveryStatus.Returned));
                break;
        }

        return result.OrderBy(x => x.OccurredAtUtc).ToList();
    }

    private string BuildCustomerId()
    {
        var customerGroup = _random.Next(1, 6);
        var customerNumber = _random.Next(1, 1500);
        return $"CUST-G{customerGroup}-{customerNumber:D4}";
    }

    private decimal GenerateAmount()
    {
        var cents = _random.Next(_options.MinAmountCents, _options.MaxAmountCents + 1);
        return cents / 100m;
    }

    private int RandomSeconds(int minInclusive, int maxInclusive)
        => _random.Next(minInclusive, maxInclusive + 1);

    private string Pick(string[] values)
        => values[_random.Next(values.Length)];

    private static OrderEvent CreateEvent(
        Guid orderId,
        string customerId,
        string category,
        string region,
        decimal amount,
        DateTimeOffset occurredAtUtc,
        OrderEventType eventType,
        PaymentStatus paymentStatus,
        InventoryStatus inventoryStatus,
        DeliveryStatus deliveryStatus)
    {
        return new OrderEvent
        {
            EventId = Guid.NewGuid(),
            OrderId = orderId,
            CustomerId = customerId,
            Category = category,
            Region = region,
            Amount = amount,
            OccurredAtUtc = occurredAtUtc,
            ProducedAtUtc = default,
            EventType = eventType,
            PaymentStatus = paymentStatus,
            InventoryStatus = inventoryStatus,
            DeliveryStatus = deliveryStatus
        };
    }

    private static void ValidateScenario(IReadOnlyList<OrderEvent> events)
    {
        if (events.Count == 0)
            throw new InvalidOperationException("Scenario must contain at least one event.");

        if (events[0].EventType != OrderEventType.OrderCreated)
            throw new InvalidOperationException("First event must be OrderCreated.");

        for (var i = 1; i < events.Count; i++)
        {
            if (events[i].OccurredAtUtc < events[i - 1].OccurredAtUtc)
                throw new InvalidOperationException("Scenario events must be time-ordered.");
        }

        var eventTypes = events.Select(e => e.EventType).ToHashSet();

        if (eventTypes.Contains(OrderEventType.PaymentConfirmed) &&
            !eventTypes.Contains(OrderEventType.InventoryReserved))
        {
            throw new InvalidOperationException("PaymentConfirmed requires InventoryReserved.");
        }

        if (eventTypes.Contains(OrderEventType.OrderDelivered) &&
            !eventTypes.Contains(OrderEventType.OrderShipped))
        {
            throw new InvalidOperationException("OrderDelivered requires OrderShipped.");
        }
    }
}
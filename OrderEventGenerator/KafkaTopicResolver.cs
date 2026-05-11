using Contracts;

namespace OrderEventGenerator;

public static class KafkaTopicResolver
{
    public static string Resolve(OrderEventType eventType) => eventType switch
    {
        OrderEventType.OrderCreated => "orders.created",
        OrderEventType.InventoryReserved => "orders.inventory.reserved",
        OrderEventType.InventoryReservationFailed => "orders.inventory.failed",
        OrderEventType.InventoryReleased => "orders.inventory.released",
        OrderEventType.PaymentConfirmed => "orders.paid",
        OrderEventType.PaymentRefundInitiated => "orders.payment.refund.initiated",
        OrderEventType.PaymentRefunded => "orders.payment.refunded",
        OrderEventType.OrderCompleted => "orders.completed",
        OrderEventType.OrderShipped => "orders.shipped",
        OrderEventType.OrderDelivered => "orders.delivered",
        OrderEventType.OrderCancelled => "orders.cancelled",
        OrderEventType.OrderReturned => "orders.returned",
        _ => throw new ArgumentOutOfRangeException(nameof(eventType), eventType, null)
    };
}
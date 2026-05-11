namespace Contracts;

public enum OrderEventType
{
    OrderCreated = 1,
    InventoryReserved = 2,
    InventoryReservationFailed = 3,
    InventoryReleased = 4,
    PaymentConfirmed = 5,
    PaymentRefundInitiated = 6,
    PaymentRefunded = 7,
    OrderCompleted = 8,
    OrderShipped = 9,
    OrderDelivered = 10,
    OrderCancelled = 11,
    OrderReturned = 12
}
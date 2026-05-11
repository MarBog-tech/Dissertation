namespace AnalyticsService.Domain;

public enum ProblemType
{
    None = 0,
    InventoryFailure = 1,
    ReservationTimeout = 2,
    PaymentTimeout = 3,
    FulfillmentTimeout = 4,
    ShippingTimeout = 5,
    DeliveryTimeout = 6,
    CancelledAfterReservation = 7,
    CancelledAfterPayment = 8,
    ReturnedAfterDelivery = 9
}
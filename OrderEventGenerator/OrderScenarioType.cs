namespace OrderEventGenerator;

public enum OrderScenarioType
{
    DeliveredSuccessfully,
    ReservationFailedCancelled,
    CancelledAfterReservation,
    CancelledAfterPayment,
    ReturnedAfterDelivery
}
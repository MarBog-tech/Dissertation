namespace AnalyticsService.Domain;

public enum SlaStage
{
    CreateToReserve = 1,
    ReserveToPay = 2,
    PayToComplete = 3,
    CompleteToShip = 4,
    ShipToDeliver = 5
}
namespace AnalyticsService.Options;

public sealed class SlaOptions
{
    public int CreateToReserveSeconds { get; set; } = 15;
    public int ReserveToPaySeconds { get; set; } = 25;
    public int PayToCompleteSeconds { get; set; } = 30;
    public int CompleteToShipSeconds { get; set; } = 30;
    public int ShipToDeliverSeconds { get; set; } = 40;
}
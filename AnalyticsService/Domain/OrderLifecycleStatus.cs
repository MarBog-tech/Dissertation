namespace AnalyticsService.Domain;

public enum OrderLifecycleStatus
{
    Unknown = 0,
    Created = 1,
    InventoryReserved = 2,
    InventoryFailed = 3,
    Paid = 4,
    Completed = 5,
    Shipped = 6,
    Delivered = 7,
    Cancelled = 8,
    Returned = 9
}
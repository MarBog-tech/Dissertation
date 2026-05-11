namespace Contracts;

public enum PaymentStatus
{
    Pending = 1,
    Paid = 2,
    RefundPending = 3,
    Refunded = 4,
    Cancelled = 5
}
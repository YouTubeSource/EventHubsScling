namespace EventHubScaling.Consumer;

internal sealed record CustomerRegistered(
    Guid CustomerId,
    string FirstName,
    string LastName,
    string Email,
    string Country,
    DateTimeOffset RegisteredAtUtc);
namespace EventHubScaling.Producer;

internal sealed class CustomerRegistered
{
    private static readonly string[] FirstNames = ["Ada", "Grace", "Linus", "Maya", "James", "Sofia", "Nora", "Ken"];
    private static readonly string[] LastNames = ["Lovelace", "Hopper", "Torvalds", "Angelou", "Baldwin", "Kovalevskaya", "Jones", "Thompson"];
    private static readonly string[] Countries = ["DE", "NL", "SE", "GB", "US", "CA", "JP", "BR"];
    
    public Guid CustomerId { get; init; }
    public string FirstName { get; init; }
    public string LastName { get; init; }
    public string Email { get; init; }
    public string Country { get; init; }
    public DateTimeOffset RegisteredAtUtc { get; init; }
    
    internal static CustomerRegistered CreateCustomer()
    {
        var firstName = FirstNames[Random.Shared.Next(FirstNames.Length)];
        var lastName = LastNames[Random.Shared.Next(LastNames.Length)];
        var country = Countries[Random.Shared.Next(Countries.Length)];

        return new CustomerRegistered
        {
            CustomerId = Guid.NewGuid(),
            FirstName = firstName,
            LastName = lastName,
            Email = $"{firstName}.{lastName}.{Random.Shared.Next(1000, 9999)}@example.test".ToLowerInvariant(),
            Country = country,
            RegisteredAtUtc = DateTimeOffset.UtcNow
        };
    }
    
}
    
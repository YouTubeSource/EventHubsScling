using Azure.Messaging.EventHubs;
using Azure.Messaging.EventHubs.Producer;

namespace EventHubScaling.Producer;

public class CustomerProducer(ILogger<CustomerProducer> logger,IConfiguration configuration) : BackgroundService
{
    
    private readonly string _instanceId =
        Environment.GetEnvironmentVariable("OTEL_SERVICE_INSTANCE_ID")
        ?? Environment.GetEnvironmentVariable("HOSTNAME")
        ?? $"producer-{Environment.ProcessId}";
    
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var connectionString = configuration.GetConnectionString("customers")
            ?? throw new InvalidOperationException("Connection string 'customers' was not provided by Aspire.");
        var eventHubName = configuration["EVENT_HUB_NAME"] ?? "customers";
        var eventsPerSecond = Math.Clamp(configuration.GetValue("EVENTS_PER_SECOND", 10), 1, 1000);
        var interval = TimeSpan.FromMilliseconds(1000d / eventsPerSecond);

        await using var producer = new EventHubProducerClient(connectionString, eventHubName);
        logger.LogInformation("Producer started: {Rate} events/s -> {EventHub}", eventsPerSecond, eventHubName);

        while (!stoppingToken.IsCancellationRequested)
        {
            var customer = CustomerRegistered.CreateCustomer();
            var eventData = new EventData(BinaryData.FromObjectAsJson(customer))
            {
                ContentType = "application/json",
                Properties =
                {
                    ["eventType"] = "CustomerRegistered"
                }
            };

            await producer.SendAsync(
                [eventData],
                new SendEventOptions { PartitionKey = customer.CustomerId.ToString("N") },
                stoppingToken);

            logger.LogInformation(
                "{InstanceId} --> Produced customer {CustomerId} {Name} ({Country})",
                _instanceId,
                customer.CustomerId,
                $"{customer.FirstName} {customer.LastName}",
                customer.Country);

            await Task.Delay(interval, stoppingToken);
        }
    }
}
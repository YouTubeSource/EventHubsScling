using System.Collections.Concurrent;
using Azure.Messaging.EventHubs;
using Azure.Messaging.EventHubs.Processor;
using Azure.Storage.Blobs;

namespace EventHubScaling.Consumer;

public class CustomerConsumer(ILogger<CustomerConsumer> logger, IConfiguration configuration) : BackgroundService
{
 private readonly ConcurrentDictionary<string, int> _eventsSinceCheckpoint = new();
    private readonly string _instanceId =
        Environment.GetEnvironmentVariable("OTEL_SERVICE_INSTANCE_ID")
        ?? Environment.GetEnvironmentVariable("HOSTNAME")
        ?? $"consumer-{Environment.ProcessId}";

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var eventHubConnection = configuration.GetConnectionString("customers")
            ?? throw new InvalidOperationException("Connection string 'customers' was not provided by Aspire.");
        var blobConnection = configuration.GetConnectionString("checkpoints")
            ?? throw new InvalidOperationException("Connection string 'checkpoints' was not provided by Aspire.");

        var eventHubName = configuration["EVENT_HUB_NAME"] ?? "customers";
        var consumerGroup = configuration["CONSUMER_GROUP"] ?? "scaling-demo";
        var containerName = configuration["CHECKPOINT_CONTAINER"] ?? "eventhub-checkpoints";

        var checkpointStore = new BlobContainerClient(blobConnection, containerName);
        await checkpointStore.CreateIfNotExistsAsync(cancellationToken: stoppingToken);

        var processor = new EventProcessorClient(
            checkpointStore,
            consumerGroup,
            eventHubConnection,
            eventHubName,
            new EventProcessorClientOptions
            {
                LoadBalancingStrategy = LoadBalancingStrategy.Greedy,
                LoadBalancingUpdateInterval = TimeSpan.FromSeconds(5),
                PartitionOwnershipExpirationInterval = TimeSpan.FromSeconds(15)
            });

        processor.PartitionInitializingAsync += args =>
        {
            logger.LogWarning(
                "INSTANCE {InstanceId} CLAIMED partition {PartitionId}",
                _instanceId,
                args.PartitionId);
            return Task.CompletedTask;
        };

        processor.PartitionClosingAsync += args =>
        {
            logger.LogWarning(
                "INSTANCE {InstanceId} RELEASED partition {PartitionId}: {Reason}",
                _instanceId,
                args.PartitionId,
                args.Reason);
            return Task.CompletedTask;
        };

        processor.ProcessEventAsync += async args =>
        {
            if (!args.HasEvent)
            {
                return;
            }

            var customer = args.Data.EventBody.ToObjectFromJson<CustomerRegistered>();
            logger.LogInformation(
                "INSTANCE {InstanceId} | PARTITION {PartitionId} | SEQUENCE {SequenceNumber} | CUSTOMER {CustomerId} {Name}",
                _instanceId,
                args.Partition.PartitionId,
                args.Data.SequenceNumber,
                customer?.CustomerId,
                customer is null ? "<invalid>" : $"{customer.FirstName} {customer.LastName}");

            var count = _eventsSinceCheckpoint.AddOrUpdate(
                args.Partition.PartitionId,
                addValue: 1,
                updateValueFactory: static (_, current) => current + 1);

            if (count % 10 == 0)
            {
                await args.UpdateCheckpointAsync(args.CancellationToken);
            }
        };

        processor.ProcessErrorAsync += args =>
        {
            logger.LogError(
                args.Exception,
                "INSTANCE {InstanceId} failed on partition {PartitionId} during {Operation}",
                _instanceId,
                args.PartitionId ?? "n/a",
                args.Operation);
            return Task.CompletedTask;
        };

        logger.LogInformation(
            "Consumer instance {InstanceId} starting; group={ConsumerGroup}, hub={EventHub}",
            _instanceId,
            consumerGroup,
            eventHubName);

        await processor.StartProcessingAsync(stoppingToken);

        try
        {
            await Task.Delay(Timeout.InfiniteTimeSpan, stoppingToken);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Normal host shutdown.
        }
        finally
        {
            await processor.StopProcessingAsync(CancellationToken.None);
        }
    }
}
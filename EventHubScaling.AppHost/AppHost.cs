using System.Text.Json.Nodes;

var builder = DistributedApplication.CreateBuilder(args);

var partitionCount = 5;
var consumerReplicas = 5;
var producerReplicas = 3;
var consumerGroup = "scaling-demo";
var eventHubName = "customers";
var blobName = "checkpoints";

var checkpoints = builder
    .AddAzureStorage("checkpoint-storage")
    .RunAsEmulator()
    .AddBlobs(blobName);

var eventHubs = builder
    .AddAzureEventHubs("event-hubs")
    .RunAsEmulator(emulator =>
    {
        emulator.WithConfiguration((JsonNode configuration) =>
        {
            var entity = configuration["UserConfig"]?["NamespaceConfig"]?[0]?["Entities"]?[0]
                         ?? throw new InvalidOperationException("The Event Hubs emulator configuration has no entity.");

            entity["PartitionCount"] = partitionCount;
        });
    });

var customers = eventHubs.AddHub(eventHubName);
customers.AddConsumerGroup(consumerGroup);

builder.AddProject<Projects.EventHubScaling_Producer>("producer")
    .WithReference(customers)
    .WithEnvironment("EVENT_HUB_NAME", eventHubName)
    .WithEnvironment("EVENTS_PER_SECOND", "10")
    .WithReplicas(producerReplicas)
    .WaitFor(customers);

builder.AddProject<Projects.EventHubScaling_Consumer>("consumer")
    .WithReference(customers)
    .WithReference(checkpoints)
    .WithEnvironment("EVENT_HUB_NAME", eventHubName)
    .WithEnvironment("CONSUMER_GROUP", consumerGroup)
    .WithEnvironment("CHECKPOINT_CONTAINER", "eventhub-checkpoints")
    .WithReplicas(consumerReplicas)
    .WaitFor(customers)
    .WaitFor(checkpoints);

builder.Build().Run();
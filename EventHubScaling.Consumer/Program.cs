using EventHubScaling.Consumer;

var builder = Host.CreateApplicationBuilder(args);

builder.AddServiceDefaults();
builder.Services.AddHostedService<CustomerConsumer>();

var host = builder.Build();
host.Run();
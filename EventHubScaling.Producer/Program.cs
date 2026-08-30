using EventHubScaling.Producer;

var builder = Host.CreateApplicationBuilder(args);

builder.AddServiceDefaults();
builder.Services.AddHostedService<CustomerProducer>();

var host = builder.Build();
host.Run();
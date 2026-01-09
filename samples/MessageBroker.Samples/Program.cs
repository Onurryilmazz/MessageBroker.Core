using MessageBroker.Core.Extensions;
using MessageBroker.Core.Kafka.Extensions;
using MessageBroker.Core.Models;
using MessageBroker.Core.Outbox;
using MessageBroker.Core.Outbox.EntityFrameworkCore;
using MessageBroker.Core.RabbitMQ.Extensions;
using MessageBroker.Core.Serialization.MessagePack;
using MessageBroker.Core.Serialization.Protobuf;
using MessageBroker.Samples.Events;
using MessageBroker.Samples.Handlers;
using Microsoft.EntityFrameworkCore;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;
using OpenTelemetry.Trace;
using Serilog;

var builder = WebApplication.CreateBuilder(args);

Log.Logger = new LoggerConfiguration()
    .ReadFrom.Configuration(builder.Configuration)
    .Enrich.FromLogContext()
    .WriteTo.Console(outputTemplate: "[{Timestamp:HH:mm:ss} {Level:u3}] {Message:lj}{NewLine}{Exception}")
    .CreateLogger();

builder.Host.UseSerilog();

builder.Services.AddControllers();
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();

builder.Services.AddOpenTelemetry()
    .WithTracing(tracing => tracing
        .AddSource("MessageBroker.Core")
        .SetResourceBuilder(ResourceBuilder.CreateDefault().AddService("MessageBroker.Samples"))
        .AddAspNetCoreInstrumentation()
        .AddHttpClientInstrumentation()
        .AddConsoleExporter())
    .WithMetrics(metrics => metrics
        .AddMeter("MessageBroker.Core")
        .AddAspNetCoreInstrumentation()
        .AddRuntimeInstrumentation()
        .AddConsoleExporter());

builder.Services.AddMessageBroker();

builder.Services.AddRabbitMQProducer(builder.Configuration.GetSection("MessageBroker"))
                .AddRabbitMQConsumer(builder.Configuration.GetSection("MessageBroker"));

builder.Services.AddKafkaProducer(builder.Configuration.GetSection("MessageBroker"))
                .AddKafkaConsumer(builder.Configuration.GetSection("MessageBroker"));

builder.Services.AddMessageOutbox(builder.Configuration.GetSection("MessageBroker"));
builder.Services.AddOutboxEntityFrameworkCore(
    options => options.UseSqlite("Data Source=outbox.db"));

builder.Services.AddRabbitMQHandler<OrderCreatedEvent, OrderCreatedHandler>(
    queueName: "orders.created",
    exchangeName: "orders",
    routingKey: "order.created");

builder.Services.AddKafkaHandler<NotificationEvent, NotificationHandler>(
    topicName: "notifications",
    createTopicIfNotExists: true,
    partitions: 3);

builder.Services.AddKafkaHandler<AnalyticsEvent, AnalyticsEventHandler>(
    topicName: "analytics",
    createTopicIfNotExists: true,
    partitions: 10);

builder.Services.AddHealthChecks();

var app = builder.Build();

if (app.Environment.IsDevelopment())
{
    app.UseSwagger();
    app.UseSwaggerUI();
}

app.UseHttpsRedirection();
app.MapControllers();
app.MapHealthChecks("/health");

using (var scope = app.Services.CreateScope())
{
    var db = scope.ServiceProvider.GetRequiredService<MessageBroker.Core.Outbox.EntityFrameworkCore.Persistence.OutboxDbContext>();
    db.Database.EnsureCreated();
}

await app.Services.RegisterRabbitMQHandlersAsync();
await app.Services.RegisterKafkaHandlersAsync();

app.Run();

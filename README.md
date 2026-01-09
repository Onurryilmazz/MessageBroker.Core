# 🚀 MessageBroker.Core

[![.NET](https://img.shields.io/badge/.NET-9.0-512BD4?style=flat-square&logo=dotnet)](https://dotnet.microsoft.com/)
[![License](https://img.shields.io/badge/License-MIT-green?style=flat-square)](LICENSE)
[![RabbitMQ](https://img.shields.io/badge/RabbitMQ-7.x-FF6600?style=flat-square&logo=rabbitmq)](https://www.rabbitmq.com/)
[![Kafka](https://img.shields.io/badge/Apache%20Kafka-2.x-231F20?style=flat-square&logo=apachekafka)](https://kafka.apache.org/)

A robust, enterprise-grade message broker infrastructure for .NET, providing a **unified abstraction** over RabbitMQ and Kafka with advanced features for reliability, observability, and high performance.

---

## 📋 Table of Contents

- [Why MessageBroker.Core?](#-why-messagebrokercore)
- [Features](#-features)
- [Architecture](#-architecture)
- [Installation](#-installation)
- [Quick Start](#-quick-start)
- [Configuration](#-configuration)
- [Usage Examples](#-usage-examples)
- [Resilience & Reliability](#-resilience--reliability)
- [Observability](#-observability)
- [Serialization](#-serialization)
- [Sample Project](#-sample-project)
- [Contributing](#-contributing)
- [License](#-license)

---

## 🤔 Why MessageBroker.Core?

Modern distributed systems require reliable, scalable messaging infrastructure. However, integrating message brokers like RabbitMQ and Kafka typically involves:

- **Boilerplate code** for connection management, serialization, and error handling
- **Broker-specific implementations** that are hard to swap or test
- **Manual resilience patterns** (retry, circuit breaker, timeout)
- **Lack of observability** making debugging distributed systems difficult
- **Message loss risk** when database and broker operations aren't atomic

**MessageBroker.Core solves these problems** by providing:

| Problem | Solution |
|---------|----------|
| Broker lock-in | Unified API - switch between RabbitMQ/Kafka without code changes |
| Unreliable messaging | Built-in Outbox pattern for guaranteed delivery |
| Complex error handling | Polly-based resilience (retry, circuit breaker, timeout) |
| Hard to debug | First-class OpenTelemetry integration |
| Performance bottlenecks | MessagePack/Protobuf serialization support |

---

## ✨ Features

### Core Capabilities

- 🔄 **Unified Abstractions** - Single API for both RabbitMQ and Kafka
- 🛡️ **Resilience** - Built-in retry, circuit breaker, and timeout policies using Polly
- 📊 **Observability** - First-class OpenTelemetry support (Tracing & Metrics)
- ✅ **Reliability** - Outbox pattern implementation for guaranteed message delivery
- 📝 **Contract Management** - Confluent Schema Registry integration with Avro
- ⚡ **High Performance** - MessagePack and Protobuf serialization
- 🔧 **Automatic Setup** - Simplified DI and automatic topology management
- 🏥 **Health Checks** - Built-in health check endpoints for both brokers

### Broker-Specific Features

**RabbitMQ:**
- Exchange/Queue topology management
- Publisher confirms
- Consumer prefetch control
- Direct queue publishing

**Kafka:**
- Partition key support for ordering
- Specific partition publishing
- Schema Registry integration
- Consumer group management

---

## 🏗️ Architecture

```mermaid
graph TB
    subgraph "Your Application"
        APP[Application Code]
    end
    
    subgraph "MessageBroker.Core"
        BROKER[IMessageBroker]
        PRODUCER[IMessageProducer]
        CONSUMER[IMessageConsumer]
        OUTBOX[Outbox Pattern]
        RESILIENCE[Resilience Pipeline]
        TELEMETRY[OpenTelemetry]
    end
    
    subgraph "Providers"
        RABBIT[RabbitMQ Provider]
        KAFKA[Kafka Provider]
    end
    
    subgraph "Serializers"
        JSON[JSON]
        MSGPACK[MessagePack]
        PROTO[Protobuf]
        AVRO[Avro]
    end
    
    subgraph "Infrastructure"
        RMQSERVER[RabbitMQ Server]
        KAFKASERVER[Kafka Cluster]
        SCHEMA[Schema Registry]
        DB[(Outbox DB)]
    end
    
    APP --> BROKER
    BROKER --> PRODUCER
    BROKER --> CONSUMER
    PRODUCER --> RESILIENCE
    PRODUCER --> OUTBOX
    OUTBOX --> DB
    RESILIENCE --> RABBIT
    RESILIENCE --> KAFKA
    RABBIT --> RMQSERVER
    KAFKA --> KAFKASERVER
    KAFKA --> SCHEMA
    PRODUCER --> TELEMETRY
    CONSUMER --> TELEMETRY
    
    PRODUCER --> JSON
    PRODUCER --> MSGPACK
    PRODUCER --> PROTO
    PRODUCER --> AVRO
```

### Project Structure

| Project | Description |
|---------|-------------|
| `MessageBroker.Core` | Core abstractions, models, resilience, observability, and serialization interfaces |
| `MessageBroker.Core.RabbitMQ` | RabbitMQ implementation with producer, consumer, and admin services |
| `MessageBroker.Core.Kafka` | Kafka implementation with producer, consumer, and admin services |
| `MessageBroker.Core.Kafka.SchemaRegistry` | Confluent Schema Registry integration with Avro serialization |
| `MessageBroker.Core.Outbox` | Outbox pattern abstractions and background processor |
| `MessageBroker.Core.Outbox.EntityFrameworkCore` | EF Core implementation for Outbox persistence |
| `MessageBroker.Core.Serialization.MessagePack` | High-performance MessagePack serializer |
| `MessageBroker.Core.Serialization.Protobuf` | Google Protobuf serializer |

---

## 📦 Installation

Add the core package and your desired provider(s):

```bash
# Core package (required)
dotnet add package MessageBroker.Core

# Broker providers (choose one or both)
dotnet add package MessageBroker.Core.RabbitMQ
dotnet add package MessageBroker.Core.Kafka

# Optional: Outbox pattern for guaranteed delivery
dotnet add package MessageBroker.Core.Outbox
dotnet add package MessageBroker.Core.Outbox.EntityFrameworkCore

# Optional: High-performance serialization
dotnet add package MessageBroker.Core.Serialization.MessagePack
dotnet add package MessageBroker.Core.Serialization.Protobuf

# Optional: Schema Registry support
dotnet add package MessageBroker.Core.Kafka.SchemaRegistry
```

---

## 🚀 Quick Start

### 1. Configure Services

```csharp
using MessageBroker.Core.Extensions;
using MessageBroker.Core.RabbitMQ.Extensions;
using MessageBroker.Core.Kafka.Extensions;

var builder = WebApplication.CreateBuilder(args);

// Add core message broker services
builder.Services.AddMessageBroker();

// Add RabbitMQ
builder.Services.AddRabbitMQProducer(builder.Configuration)
                .AddRabbitMQConsumer(builder.Configuration);

// Add Kafka
builder.Services.AddKafkaProducer(builder.Configuration)
                .AddKafkaConsumer(builder.Configuration);

// Register message handlers
builder.Services.AddRabbitMQHandler<OrderCreatedEvent, OrderCreatedHandler>(
    queueName: "orders.created",
    exchangeName: "orders",
    routingKey: "order.created");

builder.Services.AddKafkaHandler<NotificationEvent, NotificationHandler>(
    topicName: "notifications",
    partitions: 3);

var app = builder.Build();

// Start consuming messages
await app.Services.RegisterRabbitMQHandlersAsync();
await app.Services.RegisterKafkaHandlersAsync();

app.Run();
```

### 2. Publish Messages

```csharp
public class OrderService(IMessageBroker broker)
{
    public async Task CreateOrderAsync(Order order)
    {
        // Publish to RabbitMQ
        await broker.PublishToRabbitMQAsync("orders", "order.created", new OrderCreatedEvent
        {
            OrderId = order.Id,
            CustomerId = order.CustomerId,
            TotalAmount = order.TotalAmount
        });

        // Or publish to Kafka with partition key
        await broker.PublishToKafkaAsync("orders", order.CustomerId.ToString(), order);
    }
}
```

### 3. Handle Messages

```csharp
public class OrderCreatedHandler : IMessageHandler<OrderCreatedEvent>
{
    private readonly ILogger<OrderCreatedHandler> _logger;

    public OrderCreatedHandler(ILogger<OrderCreatedHandler> logger)
    {
        _logger = logger;
    }

    public async Task HandleAsync(OrderCreatedEvent message, CancellationToken cancellationToken)
    {
        _logger.LogInformation("Processing order {OrderId}", message.OrderId);
        
        // Your business logic here
        await ProcessOrderAsync(message);
    }
}
```

---

## ⚙️ Configuration

### Full Configuration Example

```json
{
  "MessageBroker": {
    "RabbitMQ": {
      "HostName": "localhost",
      "Port": 5672,
      "UserName": "guest",
      "Password": "guest",
      "VirtualHost": "/",
      "ClientId": "my-application",
      "Connection": {
        "ConnectionTimeoutMs": 30000,
        "RequestedHeartbeatSeconds": 60,
        "AutomaticRecoveryEnabled": true,
        "NetworkRecoveryIntervalMs": 5000,
        "TopologyRecoveryEnabled": true
      },
      "Producer": {
        "PublisherConfirms": true,
        "PersistentMessages": true,
        "Mandatory": false,
        "MessageTtlMs": 0
      },
      "Consumer": {
        "PrefetchCount": 50,
        "AutoAck": false
      },
      "Resilience": {
        "Retry": {
          "Enabled": true,
          "MaxRetries": 5,
          "InitialDelayMs": 100,
          "MaxDelayMs": 30000,
          "UseExponentialBackoff": true,
          "JitterFactor": 0.1
        },
        "CircuitBreaker": {
          "Enabled": true,
          "FailureRateThreshold": 0.5,
          "SamplingDurationSeconds": 30,
          "MinimumThroughput": 10,
          "BreakDurationSeconds": 30
        },
        "Timeout": {
          "Enabled": true,
          "TimeoutMs": 30000
        }
      }
    },
    "Kafka": {
      "BootstrapServers": "localhost:9092",
      "ClientId": "my-application",
      "SchemaRegistry": {
        "Url": "http://localhost:8081"
      },
      "Producer": {
        "Acks": "All",
        "EnableIdempotence": true,
        "CompressionType": "Zstd",
        "LingerMs": 20,
        "BatchSize": 131072
      },
      "Consumer": {
        "GroupId": "my-consumer-group",
        "AutoOffsetReset": "Earliest",
        "EnableAutoCommit": false
      }
    },
    "Outbox": {
      "PollingIntervalMs": 1000,
      "BatchSize": 500
    }
  }
}
```

### Minimal Configuration

```json
{
  "MessageBroker": {
    "RabbitMQ": {
      "HostName": "localhost",
      "UserName": "guest",
      "Password": "guest"
    }
  }
}
```

---

## 📖 Usage Examples

### Publishing Messages

#### Simple Publish
```csharp
// Using IMessageBroker (recommended for multi-broker scenarios)
await broker.PublishToRabbitMQAsync("exchange", "routing.key", message);
await broker.PublishToKafkaAsync("topic", message);

// Using specific producers
await broker.RabbitMQ!.PublishAsync("exchange", "routing.key", message);
await broker.Kafka!.PublishWithKeyAsync("topic", "partition-key", message);
```

#### Batch Publishing
```csharp
var orders = GetOrders();

// RabbitMQ batch
var results = await broker.RabbitMQ!.PublishBatchAsync("orders", "order.created", orders);

// Kafka batch
var results = await broker.Kafka!.PublishBatchAsync("orders", orders);

// Check results
var successCount = results.Count(r => r.IsSuccess);
var failedCount = results.Count(r => !r.IsSuccess);
```

#### Publishing with Headers
```csharp
var headers = new Dictionary<string, string>
{
    ["correlation-id"] = Guid.NewGuid().ToString(),
    ["source"] = "order-service",
    ["priority"] = "high"
};

await broker.RabbitMQ!.PublishAsync("orders", "order.created", order, headers);
```

### Guaranteed Delivery with Outbox Pattern

The Outbox pattern ensures messages are never lost, even if the broker is temporarily unavailable:

```csharp
public class OrderService(
    AppDbContext dbContext,
    IOutboxService outboxService)
{
    public async Task CreateOrderAsync(Order order)
    {
        await using var transaction = await dbContext.Database.BeginTransactionAsync();
        
        try
        {
            // 1. Save business data
            dbContext.Orders.Add(order);
            await dbContext.SaveChangesAsync();
            
            // 2. Store message in outbox (same transaction)
            await outboxService.StoreMessageAsync(
                destination: "orders",
                message: new OrderCreatedEvent { OrderId = order.Id },
                routingKey: "order.created",
                broker: "rabbitmq"  // or "kafka"
            );
            
            // 3. Commit transaction
            await transaction.CommitAsync();
        }
        catch
        {
            await transaction.RollbackAsync();
            throw;
        }
    }
}
```

The background `OutboxProcessor` automatically picks up pending messages and publishes them to the broker.

### Direct Queue Publishing (RabbitMQ)

```csharp
// Publish directly to a queue (bypasses exchange)
await broker.RabbitMQ!.PublishToQueueAsync("my-queue", message);
```

### Partition-Aware Publishing (Kafka)

```csharp
// Publish with partition key (guarantees ordering per key)
await broker.Kafka!.PublishWithKeyAsync("orders", customerId.ToString(), order);

// Publish to specific partition
await broker.Kafka!.PublishToPartitionAsync("orders", partitionNumber: 5, order);
```

---

## 🛡️ Resilience & Reliability

MessageBroker.Core uses [Polly](https://github.com/App-vNext/Polly) for enterprise-grade resilience:

### Retry Policy
```
┌─────────────────────────────────────────────────────────────┐
│ Retry with Exponential Backoff                              │
├─────────────────────────────────────────────────────────────┤
│ Attempt 1: Immediate                                        │
│ Attempt 2: Wait 100ms                                       │
│ Attempt 3: Wait 200ms                                       │
│ Attempt 4: Wait 400ms                                       │
│ Attempt 5: Wait 800ms (capped at MaxDelayMs)               │
└─────────────────────────────────────────────────────────────┘
```

### Circuit Breaker
```
┌─────────────┐    Failures > Threshold    ┌─────────────┐
│   CLOSED    │ ─────────────────────────▶ │    OPEN     │
│ (Normal)    │                            │ (Failing)   │
└─────────────┘                            └─────────────┘
       ▲                                          │
       │                                          │ After Break Duration
       │         ┌─────────────┐                  │
       │         │ HALF-OPEN   │ ◀────────────────┘
       │         │ (Testing)   │
       │         └─────────────┘
       │                │
       └────────────────┘
         Success
```

### Timeout
Prevents operations from hanging indefinitely.

---

## 📊 Observability

### OpenTelemetry Integration

```csharp
builder.Services.AddOpenTelemetry()
    .WithTracing(tracing => tracing
        .AddSource("MessageBroker.Core")
        .SetResourceBuilder(ResourceBuilder.CreateDefault().AddService("MyService"))
        .AddAspNetCoreInstrumentation()
        .AddHttpClientInstrumentation()
        .AddJaegerExporter())  // or OTLP, Zipkin, etc.
    .WithMetrics(metrics => metrics
        .AddMeter("MessageBroker.Core")
        .AddAspNetCoreInstrumentation()
        .AddPrometheusExporter());
```

### Available Metrics

| Metric | Type | Description |
|--------|------|-------------|
| `messagebroker.published.count` | Counter | Total messages published |
| `messagebroker.consumed.count` | Counter | Total messages consumed |
| `messagebroker.failed.count` | Counter | Total failed operations |
| `messagebroker.publish.duration` | Histogram | Publish operation duration |
| `messagebroker.consume.duration` | Histogram | Message processing duration |

### Distributed Tracing

All operations are automatically traced with:
- `messaging.system` - "rabbitmq" or "kafka"
- `messaging.destination` - Exchange/Topic name
- `messaging.message_id` - Unique message identifier
- `messaging.operation` - "publish" or "process"

---

## 📦 Serialization

### Default: JSON (System.Text.Json)
```csharp
// Configured by default
builder.Services.AddMessageBroker();  // Uses JSON
```

### MessagePack (High Performance)
```csharp
using MessageBroker.Core.Serialization.MessagePack;

builder.Services.AddMessagePackSerialization();
```

### Protobuf
```csharp
using MessageBroker.Core.Serialization.Protobuf;

builder.Services.AddProtobufSerialization();
```

### Avro with Schema Registry
```csharp
using MessageBroker.Core.Kafka.SchemaRegistry;

builder.Services.AddKafkaAvroSerialization(builder.Configuration);
```

### Performance Comparison

| Serializer | Speed | Size | Schema Evolution |
|------------|-------|------|------------------|
| JSON | ⭐⭐ | ⭐⭐ | ❌ |
| MessagePack | ⭐⭐⭐⭐⭐ | ⭐⭐⭐⭐ | ❌ |
| Protobuf | ⭐⭐⭐⭐ | ⭐⭐⭐⭐⭐ | ✅ |
| Avro | ⭐⭐⭐ | ⭐⭐⭐⭐⭐ | ✅ (Registry) |

---

## 🎯 Sample Project

The `samples/MessageBroker.Samples` project demonstrates:

- **Load Testing Endpoints** - High-throughput message publishing
- **Multiple Event Types** - Orders, Analytics, Notifications, Stock Prices
- **Handler Registration** - RabbitMQ and Kafka consumers
- **Outbox Integration** - Guaranteed delivery pattern
- **OpenTelemetry Setup** - Tracing and metrics

### Running the Sample

```bash
# 1. Start infrastructure (Docker required)
docker-compose up -d

# 2. Run the sample
cd samples/MessageBroker.Samples
dotnet run

# 3. Open Swagger UI
# Navigate to: https://localhost:5001/swagger
```

### Sample Endpoints

| Endpoint | Description |
|----------|-------------|
| `POST /api/loadtest/analytics` | Generate analytics events (Kafka) |
| `POST /api/loadtest/stock-prices` | Generate stock price events (Kafka with partition key) |
| `POST /api/loadtest/chat` | Generate chat messages (RabbitMQ) |
| `GET /api/loadtest/analytics/stats` | Get processing statistics |

---

## 🤝 Contributing

Contributions are welcome! Please feel free to submit a Pull Request.

1. Fork the repository
2. Create your feature branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -m 'Add amazing feature'`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

---

## 📄 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

---

## 🙏 Acknowledgments

- [Polly](https://github.com/App-vNext/Polly) - Resilience and transient-fault-handling
- [OpenTelemetry](https://opentelemetry.io/) - Observability framework
- [RabbitMQ.Client](https://www.nuget.org/packages/RabbitMQ.Client) - RabbitMQ .NET client
- [Confluent.Kafka](https://www.nuget.org/packages/Confluent.Kafka) - Kafka .NET client
- [MessagePack](https://github.com/MessagePack-CSharp/MessagePack-CSharp) - High-performance serialization

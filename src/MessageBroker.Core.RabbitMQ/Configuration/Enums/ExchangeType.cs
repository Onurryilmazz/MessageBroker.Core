namespace MessageBroker.Core.RabbitMQ.Configuration.Enums;


/// <summary>
/// Exchange types
/// </summary>
public enum ExchangeType
{
    Direct,
    Topic,
    Fanout,
    Headers
}
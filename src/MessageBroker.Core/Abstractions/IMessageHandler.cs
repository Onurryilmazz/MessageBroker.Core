using MessageBroker.Core.Models;

namespace MessageBroker.Core.Abstractions;

/// <summary>
/// Interface for message handlers
/// </summary>
/// <typeparam name="T">Type of message to handle</typeparam>
public interface IMessageHandler<T> where T : class
{
    /// <summary>
    /// Handle the received message
    /// </summary>
    /// <param name="context">Consume context containing the message and metadata</param>
    Task HandleAsync(ConsumeContext<T> context);

    /// <summary>
    /// Handle errors that occur during message processing
    /// </summary>
    /// <param name="context">Consume context containing the message and metadata</param>
    /// <param name="exception">The exception that occurred</param>
    Task HandleErrorAsync(ConsumeContext<T> context, Exception exception);
}

/// <summary>
/// Base class for message handlers with default error handling
/// </summary>
/// <typeparam name="T">Type of message to handle</typeparam>
public abstract class MessageHandlerBase<T> : IMessageHandler<T> where T : class
{
    /// <summary>
    /// Handle the received message
    /// </summary>
    public abstract Task HandleAsync(ConsumeContext<T> context);

    /// <summary>
    /// Default error handling - can be overridden
    /// </summary>
    public virtual Task HandleErrorAsync(ConsumeContext<T> context, Exception exception)
    {
        // Default implementation - just rethrow
        // Override to implement custom error handling (logging, dead letter, etc.)
        throw exception;
    }
}

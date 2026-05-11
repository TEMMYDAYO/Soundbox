using Soundbox.Domain.Models;

namespace Soundbox.App.INotificationFactory
{
    // Contract for publishing CreditEvents to the RabbitMQ queue.
    // The Kafka consumer depends on this to hand off events without knowing
    // anything about RabbitMQ internals — clean separation of concerns.
    public interface IRabbitMQPublisher
    {
        // Synchronous publish — RabbitMQ BasicPublish is fast (in-memory),
        // so blocking here is acceptable and keeps the Kafka consumer loop simple.
        void Publish(CreditEvent creditEvent);
    }
}

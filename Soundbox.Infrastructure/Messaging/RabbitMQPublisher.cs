using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using Soundbox.App.INotificationFactory;
using Soundbox.Domain.Models;
using Soundbox.Domain.Settings;
using System.Text;
using System.Text.Json;

namespace Soundbox.Infrastructure.Messaging
{
    // Implements IRabbitMQPublisher — the bridge between the Kafka consumer and the notification queue.
    // Registered as Singleton — one shared RabbitMQ channel for all publishing is efficient
    // and thread-safe for BasicPublish calls.
    public class RabbitMQPublisher : IRabbitMQPublisher, IDisposable
    {
        private readonly IConnection _connection;
        private readonly IModel _channel;
        private readonly RabbitMQSettings _settings;

        public RabbitMQPublisher(IOptions<RabbitMQSettings> settings)
        {
            _settings = settings.Value;

            var factory = new ConnectionFactory { HostName = _settings.Host };
            _connection = factory.CreateConnection();
            _channel = _connection.CreateModel();

            // Declare the dead-letter exchange (DLX).
            // Messages that exhaust all retries are routed here instead of being silently dropped.
            _channel.ExchangeDeclare("dlx", ExchangeType.Direct, durable: true);

            // Dead-letter queue — bound to the DLX with the DLQ name as the routing key.
            // Support team can inspect and reprocess failed notifications from here.
            _channel.QueueDeclare(
                queue: _settings.DeadLetterQueue,
                durable: true,
                exclusive: false,
                autoDelete: false,
                arguments: null);

            _channel.QueueBind(_settings.DeadLetterQueue, "dlx", _settings.DeadLetterQueue);

            // Main notification queue.
            // x-dead-letter-exchange wires this queue to the DLX automatically —
            // any NACK with requeue:false lands in the DLQ without extra code.
            _channel.QueueDeclare(
                queue: _settings.Queue,
                durable: true,       // survives RabbitMQ broker restart
                exclusive: false,    // multiple workers can consume
                autoDelete: false,   // stays alive when no consumers are connected
                arguments: new Dictionary<string, object>
                {
                    // Route NACKed messages to DLX → DLQ automatically
                    { "x-dead-letter-exchange",    "dlx" },
                    { "x-dead-letter-routing-key", _settings.DeadLetterQueue }
                });
        }

        public void Publish(CreditEvent creditEvent)
        {
            var body = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(creditEvent));

            var props = _channel.CreateBasicProperties();
            // Persistent = true — message survives a RabbitMQ broker restart.
            // Essential for financial events — we cannot lose payment notifications.
            props.Persistent = true;

            // BasicPublish is fast (in-memory enqueue) — Kafka consumer returns immediately.
            // This is why the architecture uses RabbitMQ as a buffer:
            // Kafka stays unblocked regardless of PayVala's response time.
            _channel.BasicPublish(
                exchange: "",
                routingKey: _settings.Queue,
                basicProperties: props,
                body: body);
        }

        public void Dispose()
        {
            _channel?.Close();
            _connection?.Close();
        }
    }
}

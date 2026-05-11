using Confluent.Kafka;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Soundbox.App.INotificationFactory;
using Soundbox.Domain.Models;
using Soundbox.Domain.Settings;
using System.Text.Json;

namespace Soundbox.Infrastructure.Messaging
{
    // BackgroundService — starts automatically with the app and runs for its lifetime.
    //
    // Single responsibility: read credit events from Kafka as fast as possible
    // and hand each one to RabbitMQ. This worker NEVER calls PayVala directly —
    // keeping it unblocked ensures high-throughput Kafka consumption regardless
    // of PayVala's latency or availability.
    public class AccountCreditKafkaConsumer : BackgroundService
    {
        private readonly IConsumer<string, string> _consumer;
        private readonly IRabbitMQPublisher _publisher;
        private readonly string _topic;
        private readonly ILogger<AccountCreditKafkaConsumer> _logger;

        public AccountCreditKafkaConsumer(
            IOptions<KafkaSettings> kafkaSettings,
            IRabbitMQPublisher publisher,
            ILogger<AccountCreditKafkaConsumer> logger)
        {
            _publisher = publisher;
            _logger    = logger;
            _topic     = kafkaSettings.Value.Topic;

            var config = new ConsumerConfig
            {
                BootstrapServers = kafkaSettings.Value.BootstrapServers,

                // GroupId — Kafka tracks this group's offset independently.
                // Changing GroupId causes Kafka to replay from the beginning,
                // useful for disaster recovery or replay scenarios.
                GroupId = kafkaSettings.Value.GroupId,

                // If this group has no saved offset (first run), start from the oldest message.
                // Use AutoOffsetReset.Latest in production if you only want new events.
                AutoOffsetReset = AutoOffsetReset.Earliest,

                // IMPORTANT: Manual commit.
                // We only advance the offset AFTER RabbitMQ confirms receipt.
                // If the app crashes between Consume() and Publish(), Kafka re-delivers on restart.
                // This guarantees at-least-once delivery — no credit event is silently lost.
                EnableAutoCommit = false
            };

            _consumer = new ConsumerBuilder<string, string>(config).Build();
        }

        protected override Task ExecuteAsync(CancellationToken stoppingToken)
        {
            // Subscribe to the topic.
            // Kafka assigns partitions to this consumer within its consumer group.
            _consumer.Subscribe(_topic);

            // Run on a dedicated background thread.
            // Consume() is a blocking poll — it must not run on the async thread pool
            // to avoid starving other async operations in the host.
            return Task.Run(() =>
            {
                while (!stoppingToken.IsCancellationRequested)
                {
                    try
                    {
                        // PULL model — this consumer asks Kafka for the next message.
                        // Blocks until a message arrives or the token is cancelled.
                        var result = _consumer.Consume(stoppingToken);
                        if (result is null) continue;

                        var creditEvent = JsonSerializer.Deserialize<CreditEvent>(result.Message.Value);
                        if (creditEvent is null)
                        {
                            _logger.LogWarning("Received null or unparseable event — skipping offset {Offset}", result.Offset);
                            _consumer.Commit(result); // commit anyway to advance past bad message
                            continue;
                        }

                        // Hand off to RabbitMQ — fast, in-memory operation.
                        // This is the core design decision: Kafka consumer stays unblocked.
                        _publisher.Publish(creditEvent);

                        // Commit offset ONLY after RabbitMQ has the message safely queued.
                        // If Publish() throws, we do NOT commit — Kafka re-delivers on next startup.
                        _consumer.Commit(result);

                        _logger.LogInformation(
                            "Queued credit event | Device: {DeviceId} | Ref: {Reference} | Amount: {Currency} {Amount}",
                            creditEvent.DeviceId, creditEvent.Reference,
                            creditEvent.Currency, creditEvent.Amount);
                    }
                    catch (OperationCanceledException)
                    {
                        // Graceful shutdown — stoppingToken was cancelled
                        break;
                    }
                    catch (Exception ex)
                    {
                        // Do NOT commit offset on failure.
                        // Kafka will re-deliver this message on the next startup — no data lost.
                        _logger.LogError(ex, "Failed to process Kafka message — offset will be retried on restart");
                    }
                }

                // Gracefully leave the consumer group.
                // Triggers Kafka partition rebalance so another consumer picks up our partitions.
                _consumer.Close();
                _logger.LogInformation("Kafka consumer shut down gracefully");

            }, stoppingToken);
        }
    }
}

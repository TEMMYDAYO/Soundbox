namespace Soundbox.Domain.Settings
{
    // Kept in Domain so all layers (App, Infrastructure, Worker) can reference them
    // without introducing circular project dependencies.
    // Each class is bound from appsettings.json via IOptions<T> in Program.cs.

    public class KafkaSettings
    {
        // Kafka broker address — e.g. "localhost:9092" locally, or cluster URL in production
        public string BootstrapServers { get; set; } = string.Empty;

        // Topic name where payment network publishes credit events — e.g. "account-credit"
        public string Topic { get; set; } = string.Empty;

        // Consumer group ID — Kafka tracks read progress (offset) per group independently
        // Change this to restart reading from the beginning without affecting other consumers
        public string GroupId { get; set; } = string.Empty;
    }

    public class RabbitMQSettings
    {
        // RabbitMQ broker host — "localhost" or container name in docker-compose
        public string Host { get; set; } = string.Empty;

        // Main queue name — Kafka consumer publishes here, Notification worker reads from here
        public string Queue { get; set; } = string.Empty;

        // Dead-letter queue — receives messages that fail after all retries are exhausted
        // Allows support team to inspect and manually reprocess failed notifications
        public string DeadLetterQueue { get; set; } = string.Empty;

        // How many messages RabbitMQ delivers to this worker before waiting for ACKs.
        // Acts as a batch size — all PrefetchCount messages are processed concurrently.
        // Must be <= PayVala's RateLimitPerMinute to avoid hitting the rate limit within one batch.
        public ushort PrefetchCount { get; set; } = 50;

        // How many times to retry a transient failure before sending to DLQ
        public int MaxRetries { get; set; } = 3;
    }

    public class PayValaSettings
    {
        // Base URL of the PayVala notification API
        public string BaseUrl { get; set; } = string.Empty;

        // API key for authenticating with PayVala — sent as X-Api-Key header
        public string ApiKey { get; set; } = string.Empty;

        // PayVala's rate limit per minute window — drives the FixedWindowRateLimiter in the worker
        // Ensure PrefetchCount <= RateLimitPerMinute so a full batch always fits in one window
        public int RateLimitPerMinute { get; set; } = 100;
    }
}

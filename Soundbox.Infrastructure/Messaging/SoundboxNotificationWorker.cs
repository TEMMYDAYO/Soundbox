using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Soundbox.App.INotificationServices;
using Soundbox.Domain.Models;
using Soundbox.Domain.Settings;
using System.Text;
using System.Text.Json;
using System.Threading.RateLimiting;

namespace Soundbox.Infrastructure.Messaging
{
    // BackgroundService — reads from the RabbitMQ notification queue and calls PayVala.
    //
    // Three design controls work together here:
    // 1. PrefetchCount   — RabbitMQ gate: limits how many unACKed messages are in-flight
    // 2. RateLimiter     — PayVala gate: limits calls per minute to respect API rate limits
    // 3. HandleFailure   — Retry gate: retries transient failures up to MaxRetries before DLQ
    //
    // All 50 prefetched messages fire concurrently via async callbacks.
    // The rate limiter is the only throttle — it queues overflow rather than dropping it.
    public class SoundboxNotificationWorker : BackgroundService
    {
        private readonly IConnection _connection;
        private readonly IModel _channel;
        private readonly IServiceScopeFactory _scopeFactory;
        private readonly RabbitMQSettings _rabbitSettings;
        private readonly ILogger<SoundboxNotificationWorker> _logger;

        // FixedWindowRateLimiter — .NET built-in (System.Threading.RateLimiting), no NuGet needed.
        // Defined here in the worker so rate limiting is owned in one place.
        // QueueLimit = PrefetchCount * 2 means overflow waits in line — never silently dropped.
        private readonly FixedWindowRateLimiter _rateLimiter;

        public SoundboxNotificationWorker(
            IOptions<RabbitMQSettings> rabbitSettings,
            IOptions<PayValaSettings> payValaSettings,
            IServiceScopeFactory scopeFactory,
            ILogger<SoundboxNotificationWorker> logger)
        {
            _rabbitSettings = rabbitSettings.Value;
            _scopeFactory   = scopeFactory;
            _logger         = logger;

            // Rate limiter: respects PayVala's per-minute window.
            // PermitLimit = RateLimitPerMinute (e.g. 100).
            // As long as PrefetchCount (50) <= RateLimitPerMinute (100),
            // every batch fits inside one window — no waiting needed under normal load.
            _rateLimiter = new FixedWindowRateLimiter(new FixedWindowRateLimiterOptions
            {
                PermitLimit          = payValaSettings.Value.RateLimitPerMinute,
                Window               = TimeSpan.FromMinutes(1),
                QueueProcessingOrder = QueueProcessingOrder.OldestFirst,
                // Queue up to 2x the batch so a second batch can wait if the window is full
                QueueLimit           = _rabbitSettings.PrefetchCount * 2
            });

            var factory = new ConnectionFactory
            {
                HostName              = _rabbitSettings.Host,
                DispatchConsumersAsync = true // required for AsyncEventingBasicConsumer
            };

            _connection = factory.CreateConnection();
            _channel    = _connection.CreateModel();

            // PrefetchCount = the RabbitMQ backpressure gate.
            // RabbitMQ will not deliver message 51 until at least one of the 50 is ACKed.
            // Works hand-in-hand with the rate limiter: both cap at the same batch size.
            _channel.BasicQos(
                prefetchSize:  0,
                prefetchCount: _rabbitSettings.PrefetchCount,
                global:        false);
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            var consumer = new AsyncEventingBasicConsumer(_channel);

            consumer.Received += async (_, ea) =>
            {
                // Acquire a permit from the rate limiter.
                // If 100 calls have already been made this minute, this line pauses automatically
                // until the window resets — no manual timer, no SemaphoreSlim needed.
                using var lease = await _rateLimiter.AcquireAsync(permitCount: 1, cancellationToken: stoppingToken);

                if (!lease.IsAcquired)
                {
                    // Rate limiter queue is full — extremely unlikely given our batch sizing.
                    // NACK without requeue — routes to DLQ for manual retry by support.
                    _channel.BasicNack(ea.DeliveryTag, multiple: false, requeue: false);
                    _logger.LogWarning("Rate limiter queue full — message sent to DLQ");
                    return;
                }

                // Await directly — NOT Task.Run / fire-and-forget.
                // Awaiting keeps the unACKed count accurate, preserving PrefetchCount backpressure.
                // With Task.Run, callbacks return immediately, RabbitMQ ignores PrefetchCount,
                // and hundreds of messages pile up uncontrolled.
                await ProcessMessageAsync(ea, stoppingToken);
            };

            _channel.BasicConsume(
                queue:   _rabbitSettings.Queue,
                autoAck: false, // manual ACK — we control exactly when each message is removed
                consumer: consumer);

            // Hold the worker alive — all work is driven by the consumer.Received callbacks above.
            await Task.Delay(Timeout.Infinite, stoppingToken);
        }

        private async Task ProcessMessageAsync(BasicDeliverEventArgs ea, CancellationToken ct)
        {
            CreditEvent? creditEvent = null;

            try
            {
                creditEvent = JsonSerializer.Deserialize<CreditEvent>(
                    Encoding.UTF8.GetString(ea.Body.ToArray()));

                // Create a scope per message — ISoundboxNotificationService is Scoped.
                // This mirrors how ASP.NET creates a scope per HTTP request.
                using var scope  = _scopeFactory.CreateScope();
                var service      = scope.ServiceProvider.GetRequiredService<ISoundboxNotificationService>();

                var result = await service.ProcessCreditEventAsync(creditEvent!, ct);

                if (result.Status)
                {
                    // ACK — RabbitMQ removes the message from the queue permanently.
                    _channel.BasicAck(ea.DeliveryTag, multiple: false);
                    _logger.LogInformation(
                        "Notified device {DeviceId} | Ref: {Reference}",
                        creditEvent?.DeviceId, creditEvent?.Reference);
                }
                else
                {
                    // Service returned failure — delegate to retry/DLQ logic.
                    HandleFailure(ea, creditEvent, result.IsTransient);
                }
            }
            catch (HttpRequestException ex)
            {
                // Network error or PayVala timeout — transient, worth retrying.
                _logger.LogWarning(ex, "Transient HTTP failure for device {DeviceId}", creditEvent?.DeviceId);
                HandleFailure(ea, creditEvent, isTransient: true);
            }
            catch (Exception ex)
            {
                // Unexpected error (deserialization failure, null ref, etc.)
                // Do NOT retry — send straight to DLQ to avoid masking bugs.
                _logger.LogError(ex, "Unhandled error for device {DeviceId} — sent to DLQ", creditEvent?.DeviceId);
                _channel.BasicNack(ea.DeliveryTag, multiple: false, requeue: false);
            }
        }

        // Decides whether to retry (transient failure) or route to DLQ (permanent failure).
        // Uses message headers to track attempt count across retries — no separate DB needed.
        private void HandleFailure(BasicDeliverEventArgs ea, CreditEvent? creditEvent, bool isTransient)
        {
            if (!isTransient)
            {
                // Permanent failure (bad DeviceId, invalid amount) — retrying will never help.
                _logger.LogWarning(
                    "Permanent failure for device {DeviceId} — sent to DLQ immediately",
                    creditEvent?.DeviceId);
                _channel.BasicNack(ea.DeliveryTag, multiple: false, requeue: false);
                return;
            }

            // Read the retry count from the message headers.
            // RabbitMQ carries headers across republishes, so the count persists reliably.
            var headers  = ea.BasicProperties.Headers ?? new Dictionary<string, object>();
            var attempts = headers.TryGetValue("x-retry-count", out var val) ? Convert.ToInt32(val) : 0;

            if (attempts < _rabbitSettings.MaxRetries)
            {
                // Build new message properties with incremented retry count in the header.
                // We republish manually rather than using requeue:true so we can mutate headers.
                // requeue:true carries the original headers — we'd lose retry tracking.
                var props = _channel.CreateBasicProperties();
                props.Persistent = true;
                props.Headers    = new Dictionary<string, object>(headers)
                {
                    ["x-retry-count"] = attempts + 1
                };

                _channel.BasicPublish(
                    exchange:        "",
                    routingKey:      _rabbitSettings.Queue,
                    basicProperties: props,
                    body:            ea.Body.ToArray());

                // ACK the original — we've safely republished with updated headers.
                _channel.BasicAck(ea.DeliveryTag, multiple: false);

                _logger.LogWarning(
                    "Requeued device {DeviceId} | Attempt {Attempt}/{Max}",
                    creditEvent?.DeviceId, attempts + 1, _rabbitSettings.MaxRetries);
            }
            else
            {
                // Exhausted all retries — send to DLQ for manual inspection by support team.
                _logger.LogError(
                    "Device {DeviceId} failed after {Max} retries — sent to DLQ | Ref: {Reference}",
                    creditEvent?.DeviceId, _rabbitSettings.MaxRetries, creditEvent?.Reference);
                _channel.BasicNack(ea.DeliveryTag, multiple: false, requeue: false);
            }
        }

        public override void Dispose()
        {
            _rateLimiter.Dispose();
            _channel?.Close();
            _connection?.Close();
            base.Dispose();
        }
    }
}

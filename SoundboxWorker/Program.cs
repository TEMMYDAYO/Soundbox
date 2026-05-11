using Soundbox.App.INotificationFactory;
using Soundbox.App.INotificationServices;
using Soundbox.App.NotificationService;
using Soundbox.Domain.Settings;
using Soundbox.Infrastructure.Messaging;
using Soundbox.Infrastructure.PayVala;

// ── Host builder ──────────────────────────────────────────────────────────────
var builder = Host.CreateApplicationBuilder(args);

// ── Configuration ─────────────────────────────────────────────────────────────
// Bind each appsettings.json section to its strongly-typed settings class.
// Use IOptions<T> injection anywhere these are needed — no magic strings.
builder.Services.Configure<KafkaSettings>(
    builder.Configuration.GetSection("Kafka"));

builder.Services.Configure<RabbitMQSettings>(
    builder.Configuration.GetSection("RabbitMQ"));

builder.Services.Configure<PayValaSettings>(
    builder.Configuration.GetSection("PayVala"));

// ── HTTP Client ───────────────────────────────────────────────────────────────
// Named client for PayVala — centralises timeout and base config.
// PayValaRepository resolves this via IHttpClientFactory.CreateClient("payvala").
builder.Services.AddHttpClient("payvala", client =>
{
    // 10-second timeout — if PayVala doesn't respond in time, treat as transient failure.
    // The worker will retry up to MaxRetries times before routing to DLQ.
    client.Timeout = TimeSpan.FromSeconds(10);
});

// ── Infrastructure ────────────────────────────────────────────────────────────

// Singleton publisher — one shared RabbitMQ connection/channel for all publishing.
// BasicPublish is thread-safe, so a single channel handles concurrent Kafka events efficiently.
builder.Services.AddSingleton<IRabbitMQPublisher, RabbitMQPublisher>();

// Scoped — one PayValaRepository instance per message (per DI scope created in the worker).
// No shared state in this class, so Scoped is the correct lifetime.
builder.Services.AddScoped<IPayValaRepository, PayValaRepository>();

// ── App Layer ─────────────────────────────────────────────────────────────────

// Scoped — mirrors how service classes are registered in ASP.NET controller projects.
// The worker creates one scope per message via IServiceScopeFactory.
builder.Services.AddScoped<ISoundboxNotificationService, SoundboxNotificationService>();

// ── Background Workers ────────────────────────────────────────────────────────

// Worker 1: Kafka Consumer
// Reads from the "account-credit" Kafka topic and publishes each event to RabbitMQ.
// Runs continuously — never calls PayVala directly, ensuring high-throughput Kafka reads.
builder.Services.AddHostedService<AccountCreditKafkaConsumer>();

// Worker 2: RabbitMQ Notification Worker
// Reads from the RabbitMQ "soundbox-notify" queue and calls PayVala at a controlled rate.
// Rate-limited by FixedWindowRateLimiter (per minute) and throttled by RabbitMQ PrefetchCount.
builder.Services.AddHostedService<SoundboxNotificationWorker>();

// ── Scaling note ──────────────────────────────────────────────────────────────
// To increase PayVala throughput, register SoundboxNotificationWorker multiple times:
//   builder.Services.AddHostedService<SoundboxNotificationWorker>(); // second worker
// Each worker instance runs its own rate limiter, so total calls = N workers × RateLimitPerMinute.
// Alternatively, deploy multiple container instances — RabbitMQ distributes messages across all.

// ── Build and run ─────────────────────────────────────────────────────────────
var host = builder.Build();
host.Run();

# Soundbox — Multilingual Payment Notification System

> Real-time fintech notification system that announces payment amount and sender name
> on a merchant's soundbox device via audio — in the merchant's chosen language.
>
> Supports: **English · Yoruba · Igbo · Hausa · Nigerian Pidgin**

Built on an event-driven architecture using **Kafka**, **RabbitMQ**, and **ASP.NET Core Worker Services**,
designed to handle high-volume payment events reliably — the same pattern used by OPay and Moniepoint soundbox infrastructure.

---

## Architecture

```
Payment Network
      │
      ▼
[Kafka Topic: account-credit]       ← high volume, many events/sec
      │
      ▼
[Worker 1 — AccountCreditKafkaConsumer]
      │  reads fast, commits only after RabbitMQ confirms
      │  never calls PayVala directly — stays unblocked
      ▼
[RabbitMQ Queue: soundbox-notify]   ← buffer / shock absorber
      │
      ▼
[Worker 2 — SoundboxNotificationWorker]
      │  FixedWindowRateLimiter: 100 calls/min
      │  PrefetchCount: 50 messages at a time
      │  Retry: up to 3x on transient failure
      ▼
[PayVala API]                        ← sends push to soundbox
      │
      ▼
[Merchant Soundbox 🔊]
  "Credit alert! Five thousand naira from John Doe"
```

**Why Kafka → RabbitMQ instead of Kafka → PayVala directly?**

| Problem | Solution |
|---|---|
| PayVala has rate limits | RabbitMQ buffers the load |
| PayVala can go down | Messages wait safely in queue |
| Kafka consumer should never block | RabbitMQ publish is instant (in-memory) |
| Need retry on failure | RabbitMQ retry via header-based counter |
| Need failure visibility | Dead-letter queue (DLQ) for failed messages |

---

## Project Structure

```
Soundbox.Domain/                ← no dependencies — pure models and contracts
├── Models/
│   └── CreditEvent.cs          ← payment event shape from Kafka
├── DTOS/Response/
│   └── SoundboxResponse.cs     ← unified response with retry signal (IsTransient)
└── Settings/
    └── MessagingSettings.cs    ← KafkaSettings, RabbitMQSettings, PayValaSettings

Soundbox.App/                   ← depends on Domain only
├── INotificationFactory/
│   ├── IPayValaRepository.cs   ← HTTP contract
│   └── IRabbitMQPublisher.cs   ← queue contract
├── INotificationServices/
│   └── ISoundboxNotificationService.cs
└── NotificationService/
    └── SoundboxNotificationService.cs  ← validates + orchestrates delivery

Soundbox.Infrastructure/        ← implements interfaces from App
├── Messaging/
│   ├── AccountCreditKafkaConsumer.cs   ← Worker 1: Kafka → RabbitMQ
│   ├── RabbitMQPublisher.cs            ← publishes to queue
│   └── SoundboxNotificationWorker.cs  ← Worker 2: RabbitMQ → PayVala
└── PayVala/
    └── PayValaRepository.cs            ← HTTP calls to PayVala

SoundboxWorker/                 ← entry point
├── Program.cs                  ← DI wiring
├── appsettings.json            ← config
└── docker-compose.yml          ← local Kafka + RabbitMQ
```

---

## Key Design Decisions

### Rate limiting — FixedWindowRateLimiter (not SemaphoreSlim)
```csharp
_rateLimiter = new FixedWindowRateLimiter(new FixedWindowRateLimiterOptions
{
    PermitLimit = payValaSettings.RateLimitPerMinute,  // 100
    Window      = TimeSpan.FromMinutes(1),
    QueueLimit  = rabbitSettings.PrefetchCount * 2     // overflow waits, never dropped
});
```
.NET built-in (`System.Threading.RateLimiting`) — automatic clock management, no manual timer resets.

### Batch concurrency — await directly, not Task.Run
All 50 prefetched messages fire concurrently via async callbacks. `await` is used directly inside `consumer.Received` — **not** `_ = Task.Run(...)`. Fire-and-forget breaks PrefetchCount backpressure and silently swallows exceptions.

### Retry with DLQ — header-based counter
```
Transient failure (PayVala down):
  → republish with x-retry-count: 1 → retry up to MaxRetries
  → after MaxRetries: NACK → DLQ

Permanent failure (bad DeviceId, zero amount):
  → NACK → DLQ immediately — no retries wasted
```

Headers are mutated on republish (not `requeue:true`) so retry count is tracked and visible in the RabbitMQ management UI.

---

## How to Run Locally

**Prerequisites:** Docker Desktop, .NET 8 SDK

```bash
# 1. Clone the repo
git clone https://github.com/YOUR-USERNAME/payvala-soundbox.git
cd payvala-soundbox

# 2. Start Kafka + RabbitMQ
docker-compose up -d

# 3. Add your PayVala API key to appsettings.json
# SoundboxWorker/appsettings.json → PayVala.ApiKey

# 4. Run the worker
cd SoundboxWorker
dotnet run
```

**RabbitMQ management UI:** http://localhost:15672 (guest / guest)
- Monitor `soundbox-notify` queue depth
- Inspect `soundbox-notify-failed` DLQ for failed notifications

---

## Configuration

| Key | Default | Description |
|---|---|---|
| `Kafka.BootstrapServers` | `localhost:9092` | Kafka broker address |
| `Kafka.Topic` | `account-credit` | Topic for payment events |
| `Kafka.GroupId` | `soundbox-consumer-group` | Consumer group — tracks read progress |
| `RabbitMQ.PrefetchCount` | `50` | Messages per batch — must be ≤ RateLimitPerMinute |
| `RabbitMQ.MaxRetries` | `3` | Retries before routing to DLQ |
| `PayVala.RateLimitPerMinute` | `100` | PayVala's per-minute API limit |
| `PayVala.ApiKey` | — | Your PayVala API key |

---

## Language Support

| Enum value | Language |
|---|---|
| `0` | English (default) |
| `1` | Yoruba |
| `2` | Igbo |
| `3` | Hausa |
| `4` | Nigerian Pidgin |

Language is included in the PayVala payload — the soundbox device plays the announcement in the merchant's chosen language.

---

## Tech Stack

| Layer | Technology |
|---|---|
| Message broker (streaming) | Apache Kafka |
| Message broker (queuing) | RabbitMQ |
| Rate limiting | .NET `System.Threading.RateLimiting` |
| Background workers | .NET `BackgroundService` |
| Notification delivery | PayVala API (HTTP) |
| Language | C# · .NET 8 |
| Architecture | Clean Architecture (Domain → App → Infrastructure) |

---

## Author

**Temidayo Adeoti** — Backend Engineer · HabariPay (GTCO Group)

🔗 [linkedin.com/in/temidayo-adeoti-02099abb](https://linkedin.com/in/temidayo-adeoti-02099abb)
📄 [Published Research — Blockchain for Autonomous Systems](https://doi.org/10.24018/ejece.2022.6.4.456)

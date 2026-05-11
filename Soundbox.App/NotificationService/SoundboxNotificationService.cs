using Soundbox.App.INotificationFactory;
using Soundbox.App.INotificationServices;
using Soundbox.Domain.DTOS.Response;
using Soundbox.Domain.Models;

namespace Soundbox.App.NotificationService
{
    // Orchestrates the full flow: validate → send to PayVala → return structured result.
    // Registered as Scoped — one instance per message processed by the worker.
    // Primary constructor pattern — clean, no boilerplate assignment.
    public class SoundboxNotificationService(IPayValaRepository payValaRepository)
        : ISoundboxNotificationService
    {
        public async Task<SoundboxResponse> ProcessCreditEventAsync(
            CreditEvent creditEvent, CancellationToken ct)
        {
            // Guard: reject events with missing DeviceId or zero/negative amount.
            // These are permanent failures — retrying won't fix bad data.
            if (string.IsNullOrWhiteSpace(creditEvent.DeviceId))
                return Fail("01", "DeviceId is missing — cannot route notification", isTransient: false);

            if (creditEvent.Amount <= 0)
                return Fail("01", $"Invalid amount: {creditEvent.Amount} — notification skipped", isTransient: false);

            // Attempt PayVala delivery
            var sent = await payValaRepository.SendNotificationAsync(creditEvent, ct);

            if (sent)
                return new SoundboxResponse
                {
                    Status     = true,
                    StatusCode = "00",
                    Message    = $"Soundbox notified: device {creditEvent.DeviceId} | {creditEvent.Currency} {creditEvent.Amount:N2}",
                    Data       = creditEvent
                };

            // PayVala returned a non-success status code.
            // Treat as transient — PayVala may be under load or briefly unavailable.
            // The worker will retry up to MaxRetries before routing to DLQ.
            return Fail("01", $"PayVala rejected notification for device {creditEvent.DeviceId}", isTransient: true);
        }

        // Helper to build consistent failure responses
        private static SoundboxResponse Fail(string code, string message, bool isTransient) =>
            new()
            {
                Status      = false,
                StatusCode  = code,
                Message     = message,
                IsTransient = isTransient
            };
    }
}

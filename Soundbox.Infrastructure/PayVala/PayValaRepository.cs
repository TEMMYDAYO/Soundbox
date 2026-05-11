using Microsoft.Extensions.Options;
using Soundbox.App.INotificationFactory;
using Soundbox.Domain.Models;
using Soundbox.Domain.Settings;
using System.Text;
using System.Text.Json;

namespace Soundbox.Infrastructure.PayVala
{
    // Implements IPayValaRepository — the ONLY place in the solution that knows about PayVala HTTP.
    // Rate limiting is owned by SoundboxNotificationWorker, not here.
    // This class has one job: build the request and call PayVala.
    // Registered as Scoped — one instance per message processed.
    public class PayValaRepository(
        IHttpClientFactory httpClientFactory,
        IOptions<PayValaSettings> settings) : IPayValaRepository
    {
        private readonly PayValaSettings _settings = settings.Value;

        public async Task<bool> SendNotificationAsync(CreditEvent creditEvent, CancellationToken ct)
        {
            var client = httpClientFactory.CreateClient("payvala");

            // Build the notification payload — only the fields PayVala needs.
            // Language drives the audio announcement on the soundbox device.
            var payload = new
            {
                deviceId   = creditEvent.DeviceId,
                amount     = creditEvent.Amount,
                currency   = creditEvent.Currency,
                reference  = creditEvent.Reference,
                senderName = creditEvent.SenderName,
                language   = creditEvent.Language.ToString(), // e.g. "Yoruba", "Igbo", "English"
                creditedAt = creditEvent.CreditedAt
            };

            var request = new HttpRequestMessage(HttpMethod.Post, $"{_settings.BaseUrl}/notify")
            {
                Content = new StringContent(
                    JsonSerializer.Serialize(payload),
                    Encoding.UTF8,
                    "application/json")
            };

            // PayVala API key authentication — passed in the X-Api-Key header.
            // Key is stored in appsettings.json / environment variables — never hardcoded.
            request.Headers.Add("X-Api-Key", _settings.ApiKey);

            var response = await client.SendAsync(request, ct);

            // Return true only on 2xx — anything else triggers the retry/DLQ logic in the worker.
            return response.IsSuccessStatusCode;
        }
    }
}

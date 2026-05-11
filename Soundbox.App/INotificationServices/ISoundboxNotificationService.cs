using Soundbox.Domain.DTOS.Response;
using Soundbox.Domain.Models;

namespace Soundbox.App.INotificationServices
{
    // Orchestrator contract — coordinates validation and PayVala delivery.
    // The RabbitMQ worker depends on this interface, not the concrete service,
    // making it easy to swap implementations or mock in tests.
    public interface ISoundboxNotificationService
    {
        // Validates the event, calls PayVala, and returns a structured response
        // with Status, StatusCode, and IsTransient to guide the worker's ACK/NACK/retry decision.
        Task<SoundboxResponse> ProcessCreditEventAsync(CreditEvent creditEvent, CancellationToken ct);
    }
}

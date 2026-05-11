using Soundbox.Domain.Models;

namespace Soundbox.App.INotificationFactory
{
    // Contract for calling the PayVala notification API.
    // Infrastructure implements this — App layer never knows about HTTP details.
    // This inversion keeps the App layer testable and independent of third-party SDK changes.
    public interface IPayValaRepository
    {
        // Returns true if PayVala accepted and queued the notification.
        // Returns false on 4xx/5xx — caller decides whether to retry or DLQ.
        Task<bool> SendNotificationAsync(CreditEvent creditEvent, CancellationToken ct);
    }
}

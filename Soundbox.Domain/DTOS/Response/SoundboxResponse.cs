namespace Soundbox.Domain.DTOS.Response
{
    // Unified response shape across the solution — mirrors the pattern used in enterprise APIs.
    // Status + StatusCode gives the worker clear ACK/NACK/retry signals.
    public class SoundboxResponse
    {
        // true = success, false = failure
        public bool Status { get; set; }

        // Human-readable result message for logging
        public string Message { get; set; } = string.Empty;

        // "00" = success, "01" = failure — consistent with CBN/fintech response code convention
        public string StatusCode { get; set; } = string.Empty;

        // Optional payload — carries the processed CreditEvent back for logging
        public dynamic? Data { get; set; }

        // Signals whether the failure is transient (PayVala down, timeout)
        // or permanent (bad payload, invalid DeviceId).
        // The worker uses this to decide: retry vs. send to DLQ immediately.
        public bool IsTransient { get; set; }
    }
}

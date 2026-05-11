namespace Soundbox.Domain.Models
{
    // The event that arrives from the payment network via Kafka.
    // Contains everything needed to identify the device and notify the merchant.
    public class CreditEvent
    {
        // Bank account that received the credit — used to look up the mapped soundbox device
        public string AccountNumber { get; set; } = string.Empty;

        // The soundbox device ID mapped to this account — sent to PayVala for notification routing
        public string DeviceId { get; set; } = string.Empty;

        // Transaction amount — announced aloud by the soundbox
        public decimal Amount { get; set; }

        // Currency code — default NGN for Nigerian naira
        public string Currency { get; set; } = "NGN";

        // Unique transaction reference — used for idempotency and audit
        public string Reference { get; set; } = string.Empty;

        // Timestamp of when the credit hit the account
        public DateTime CreditedAt { get; set; }

        // Sender name if available — announced by soundbox alongside amount
        public string SenderName { get; set; } = string.Empty;

        // Preferred language for the audio announcement
        // Supported: English (default), Yoruba, Igbo, Hausa, Pidgin
        public NotificationLanguage Language { get; set; } = NotificationLanguage.English;
    }

    // Language options for the soundbox audio announcement
    public enum NotificationLanguage
    {
        English = 0,
        Yoruba  = 1,
        Igbo    = 2,
        Hausa   = 3,
        Pidgin  = 4
    }
}

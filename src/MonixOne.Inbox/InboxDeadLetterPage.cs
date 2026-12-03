using System.Text.Json.Serialization;

namespace MonixOne.Inbox;

/// <summary>Страница списка DLQ в порядке убывания времени создания и id.</summary>
/// <param name="Entries">Записи текущей страницы.</param>
/// <param name="HasMore">В выборке есть записи для следующей страницы.</param>
public sealed record InboxDeadLetterPage(
    [property: JsonPropertyName("entries")] IReadOnlyList<InboxDeadLetterEntry> Entries,
    [property: JsonPropertyName("hasMore")] bool HasMore
);

/// <summary>Сводка записи DLQ для списка. Время создания хранится в UTC.</summary>
public sealed record InboxDeadLetterEntry(
    [property: JsonPropertyName("id")] Guid Id,
    [property: JsonPropertyName("createdAt")] DateTimeOffset CreatedAt,
    [property: JsonPropertyName("category")] string Category,
    [property: JsonPropertyName("code")] string Code,
    [property: JsonPropertyName("reason")] string Reason,
    [property: JsonPropertyName("handlerId")] string HandlerId,
    [property: JsonPropertyName("subscriptionId")] string SubscriptionId,
    [property: JsonPropertyName("eventId")] string? EventId,
    [property: JsonPropertyName("eventType")] string? EventType,
    [property: JsonPropertyName("inboxId")] Guid? InboxId,
    [property: JsonPropertyName("relatedInboxId")] Guid? RelatedInboxId
);

using System.Data;
using System.Text.Json;
using System.Text.Json.Nodes;
using LinqToDB;
using LinqToDB.Data;
using LinqToDB.DataProvider.PostgreSQL;
using LinqToDB.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;
using MonixOne.Inbox.Intake;
using MonixOne.Inbox.Processing;
using MonixOne.Inbox.Registration;

namespace MonixOne.Inbox;

/// <summary>
/// Scoped API чтения истории, чтения и удаления записей DLQ.
/// Используйте отдельный DI scope вне бизнес-транзакции обработчика.
/// Миграции выполняются при запуске host; API не создаёт таблицы неявно.
/// </summary>
public sealed class InboxAdministration<TDbContext>
    where TDbContext : DbContext
{
    private static readonly JsonSerializerOptions _json = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        MaxDepth = 256,
    };
    private readonly TDbContext _context;
    private readonly string _schema;

    internal InboxAdministration(TDbContext context, InboxCatalog<TDbContext> catalog)
    {
        _context = context;
        _schema = catalog.Settings.Schema;
    }

    /// <summary>
    /// Читает событие, состояние sequence и страницу истории всех его прогонов.
    /// Все запросы страницы выполняются в одной RepeatableRead-транзакции.
    /// </summary>
    /// <param name="inboxId">
    /// Id сохранённого события. Для неизвестного id возвращается null.
    /// </param>
    /// <param name="afterJournalId">
    /// Исключительная нижняя граница id журнала; 0 для первой страницы.
    /// Для продолжения передайте NextJournalId предыдущей страницы.
    /// </param>
    /// <param name="pageSize">
    /// Количество записей журнала, от 1 до 200; по умолчанию 50.
    /// Связанные попытки и DLQ загружаются пакетными запросами.
    /// </param>
    /// <param name="cancellationToken">
    /// Отмена чтения и ожидания подключения к БД.
    /// </param>
    public Task<InboxHistoryPage?> ReadHistoryAsync(
        Guid inboxId,
        long afterJournalId = 0,
        int pageSize = 50,
        CancellationToken cancellationToken = default
    ) => ReadAsync(inboxId, null, afterJournalId, pageSize, cancellationToken);

    /// <summary>
    /// Читает выбранную DLQ-запись и историю связанного оригинала.
    /// Для invalid_message история доступна без записи inbox.
    /// При конфликте journal содержит ссылки на затронутые оригиналы;
    /// их полную историю можно отдельно прочитать через ReadHistoryAsync.
    /// </summary>
    /// <param name="deadLetterId">
    /// Id DLQ-записи. Для неизвестного id возвращается null.
    /// </param>
    /// <param name="afterJournalId">
    /// Исключительная нижняя граница id журнала; 0 для первой страницы.
    /// </param>
    /// <param name="pageSize">
    /// Количество записей журнала, от 1 до 200; по умолчанию 50.
    /// </param>
    /// <param name="cancellationToken">
    /// Отмена чтения и ожидания подключения к БД.
    /// </param>
    public Task<InboxHistoryPage?> ReadDeadLetterAsync(
        Guid deadLetterId,
        long afterJournalId = 0,
        int pageSize = 50,
        CancellationToken cancellationToken = default
    ) => ReadAsync(null, deadLetterId, afterJournalId, pageSize, cancellationToken);

    /// <summary>
    /// Читает страницу списка DLQ по убыванию времени создания и id.
    /// Полные данные записи доступны через ReadDeadLetterAsync.
    /// </summary>
    /// <param name="dateFrom">Включительная нижняя граница времени создания DLQ.</param>
    /// <param name="dateTo">Исключительная верхняя граница времени создания DLQ.</param>
    /// <param name="page">Номер страницы, начиная с 1.</param>
    /// <param name="pageSize">Размер страницы от 1 до 200. По умолчанию 50.</param>
    /// <param name="cancellationToken">Отмена чтения и ожидания подключения к БД.</param>
    public Task<InboxDeadLetterPage> ReadDeadLettersAsync(
        DateTimeOffset? dateFrom = null,
        DateTimeOffset? dateTo = null,
        int page = 1,
        int pageSize = 50,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(page, 1);
        ValidatePageSize(pageSize);
        if (dateFrom > dateTo)
            throw new ArgumentOutOfRangeException(
                nameof(dateTo),
                "Date to must be on or after date from."
            );
        var offset = ((long)page - 1) * pageSize;
        if (offset > int.MaxValue)
            throw new ArgumentOutOfRangeException(
                nameof(page),
                "Page offset exceeds the supported range."
            );

        EnsureOwnTransaction();
        return _context
            .Database.CreateExecutionStrategy()
            .ExecuteAsync(
                async cancellation =>
                {
                    await using var data = Connection();
                    IQueryable<InboxDlqRow> query = data.GetTable<InboxDlqRow>()
                        .SchemaName(_schema);
                    if (dateFrom is { } from)
                    {
                        var fromUtc = from.ToUniversalTime();
                        query = query.Where(x => x.CreatedAt >= fromUtc);
                    }
                    if (dateTo is { } to)
                    {
                        var toUtc = to.ToUniversalTime();
                        query = query.Where(x => x.CreatedAt < toUtc);
                    }

                    var entries = await query
                        .OrderByDescending(x => x.CreatedAt)
                        .ThenByDescending(x => x.Id)
                        .Skip((int)offset)
                        .Take(pageSize + 1)
                        .Select(x => new InboxDeadLetterEntry(
                            x.Id,
                            x.CreatedAt,
                            x.Category,
                            x.Code,
                            x.Reason,
                            x.HandlerId,
                            x.SubscriptionId,
                            x.EventId,
                            x.EventType,
                            x.InboxId,
                            x.RelatedInboxId
                        ))
                        .ToListAsyncLinqToDB(cancellation);
                    var hasMore = entries.Count > pageSize;
                    if (hasMore)
                        entries.RemoveAt(pageSize);
                    return new InboxDeadLetterPage(entries, hasMore);
                },
                cancellationToken
            );
    }

    /// <summary>
    /// Удаляет выбранные DLQ-записи одной транзакцией. Сохраняет историю исходных событий и попыток.
    /// </summary>
    /// <param name="deadLetterIds">
    /// Идентификаторы записей DLQ. Повторяющиеся и отсутствующие идентификаторы не влияют на результат.
    /// </param>
    /// <param name="cancellationToken">Отмена операции.</param>
    /// <returns>Число DLQ-записей, удалённых успешной попыткой операции.</returns>
    public async Task<int> DeleteDeadLettersAsync(
        IReadOnlyCollection<Guid> deadLetterIds,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(deadLetterIds);
        EnsureOwnTransaction();
        cancellationToken.ThrowIfCancellationRequested();
        if (deadLetterIds.Count == 0)
            return 0;

        var ids = deadLetterIds.Distinct().ToArray();
        return await _context
            .Database.CreateExecutionStrategy()
            .ExecuteAsync(
                async cancellation =>
                {
                    await using var transaction = await _context.Database.BeginTransactionAsync(
                        IsolationLevel.ReadCommitted,
                        cancellation
                    );
                    await using var data = Connection(transaction);
                    var letters = data.GetTable<InboxDlqRow>().SchemaName(_schema);
                    // Lock parents first so a concurrent FK insert cannot add a journal link during deletion.
                    var lockedIds = await letters
                        .Where(x => Enumerable.Contains(ids, x.Id))
                        .OrderBy(x => x.Id)
                        .AsPostgreSQL()
                        .SubQueryTableHint(PostgreSQLHints.ForUpdate)
                        .Select(x => x.Id)
                        .ToArrayAsyncLinqToDB(cancellation);
                    if (lockedIds.Length == 0)
                        return 0;

                    var journal = data.GetTable<InboxJournalRow>()
                        .SchemaName(_schema)
                        .Where(x =>
                            x.DlqId != null && Enumerable.Contains(lockedIds, x.DlqId.Value)
                        );
                    await journal
                        .Where(x => x.InboxId == null && x.AttemptId == null)
                        .DeleteAsync(cancellation);
                    await journal
                        .Where(x => x.InboxId != null || x.AttemptId != null)
                        .Set(x => x.DlqId, (Guid?)null)
                        .UpdateAsync(cancellation);
                    var deleted = await letters
                        .Where(x => Enumerable.Contains(lockedIds, x.Id))
                        .DeleteAsync(cancellation);
                    await transaction.CommitAsync(cancellation);
                    return deleted;
                },
                cancellationToken
            );
    }

    private Task<InboxHistoryPage?> ReadAsync(
        Guid? inboxId,
        Guid? deadLetterId,
        long afterJournalId,
        int pageSize,
        CancellationToken token
    )
    {
        ArgumentOutOfRangeException.ThrowIfNegative(afterJournalId);
        ValidatePageSize(pageSize);
        EnsureOwnTransaction();
        return _context
            .Database.CreateExecutionStrategy()
            .ExecuteAsync<InboxHistoryPage?>(
                async cancellation =>
                {
                    await using var transaction = await _context.Database.BeginTransactionAsync(
                        IsolationLevel.RepeatableRead,
                        cancellation
                    );
                    await using var data = Connection(transaction);
                    var letters = data.GetTable<InboxDlqRow>().SchemaName(_schema);
                    InboxDlqRow? letter = null;
                    if (deadLetterId is not null)
                    {
                        letter = await letters.SingleOrDefaultAsyncLinqToDB(
                            x => x.Id == deadLetterId,
                            cancellation
                        );
                        if (letter is null)
                            return null;
                    }
                    var currentInboxId = letter is null
                        ? inboxId
                        : letter.InboxId ?? letter.RelatedInboxId;
                    var row = currentInboxId is null
                        ? null
                        : await data.GetTable<InboxRow>()
                            .SchemaName(_schema)
                            .SingleOrDefaultAsyncLinqToDB(
                                x => x.Id == currentInboxId,
                                cancellation
                            );
                    if (row is null && letter is null)
                        return null;
                    var state = row is null
                        ? null
                        : await data.GetTable<InboxStateRow>()
                            .SchemaName(_schema)
                            .SingleOrDefaultAsyncLinqToDB(
                                x =>
                                    x.HandlerId == row.HandlerId
                                    && x.Producer == row.Producer
                                    && x.SequenceScope == row.SequenceScope
                                    && x.ObjectKey == row.ObjectKey,
                                cancellation
                            );
                    var rows = await data.GetTable<InboxJournalRow>()
                        .SchemaName(_schema)
                        .Where(x =>
                            x.Id > afterJournalId
                            && (
                                currentInboxId != null && x.InboxId == currentInboxId
                                || deadLetterId != null && x.DlqId == deadLetterId
                            )
                        )
                        .OrderBy(x => x.Id)
                        .Take(pageSize + 1)
                        .ToListAsyncLinqToDB(cancellation);
                    var more = rows.Count > pageSize;
                    if (more)
                        rows.RemoveAt(pageSize);
                    var attemptIds = rows.Where(x => x.AttemptId is not null)
                        .Select(x => x.AttemptId!.Value)
                        .Distinct()
                        .ToArray();
                    var dlqIds = rows.Where(x => x.DlqId is not null)
                        .Select(x => x.DlqId!.Value)
                        .Distinct()
                        .ToArray();
                    var attempts =
                        attemptIds.Length == 0
                            ? []
                            : await data.GetTable<InboxAttemptRow>()
                                .SchemaName(_schema)
                                .Where(x => Enumerable.Contains(attemptIds, x.AttemptId))
                                .ToListAsyncLinqToDB(cancellation);
                    var dlqs =
                        dlqIds.Length == 0
                            ? []
                            : await letters
                                .Where(x => Enumerable.Contains(dlqIds, x.Id))
                                .ToListAsyncLinqToDB(cancellation);
                    var attemptSnapshots = attempts.ToDictionary(
                        x => x.AttemptId,
                        x => Snapshot(x)!.Value
                    );
                    var dlqSnapshots = dlqs.ToDictionary(x => x.Id, x => Snapshot(x)!.Value);
                    var entries = rows.Select(x => new InboxHistoryEntry(
                            x.Id,
                            Snapshot(x)!.Value,
                            x.AttemptId is { } a && attemptSnapshots.TryGetValue(a, out var attempt)
                                ? attempt
                                : null,
                            x.DlqId is { } d && dlqSnapshots.TryGetValue(d, out var dlq)
                                ? dlq
                                : null
                        ))
                        .ToArray();
                    var page = new InboxHistoryPage(
                        Snapshot(row),
                        Snapshot(state),
                        Snapshot(letter),
                        entries,
                        more ? rows[^1].Id : null
                    );
                    await transaction.CommitAsync(cancellation);
                    return page;
                },
                token
            );
    }

    private DataConnection Connection(IDbContextTransaction? transaction = null)
    {
        var data = transaction is null
            ? _context.CreateLinqToDBConnection()
            : _context.CreateLinqToDBConnection(transaction);
        if (_context.Database.GetCommandTimeout() is { } timeout)
            data.CommandTimeout = timeout;
        return data;
    }

    private static void ValidatePageSize(int pageSize)
    {
        if (pageSize is < 1 or > 200)
            throw new ArgumentOutOfRangeException(
                nameof(pageSize),
                "Page size must be between 1 and 200."
            );
    }

    private void EnsureOwnTransaction()
    {
        if (_context.Database.CurrentTransaction is not null)
            throw new InvalidOperationException(
                "Inbox administration requires a separate scope outside a transaction."
            );
    }

    private static JsonElement? Snapshot<T>(T? row)
        where T : class
    {
        if (row is null)
            return null;
        var node = JsonSerializer.SerializeToNode(row, _json)!;
        // Expose stored jsonb as JSON values rather than strings containing escaped JSON.
        foreach (var field in new[] { "envelope", "source", "details", "diagnostics", "settings" })
            if (node[field] is JsonValue value && value.TryGetValue<string>(out var json))
                node[field] = JsonNode.Parse(json, documentOptions: new() { MaxDepth = 256 });
        return JsonSerializer.SerializeToElement(node, _json);
    }
}

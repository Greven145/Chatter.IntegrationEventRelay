using Chatter.IntegrationEventRelay.Cdc.Polling;
using Chatter.IntegrationEventRelay.Cdc.Sql;
using Chatter.IntegrationEventRelay.Core.Abstractions;
using Chatter.IntegrationEventRelay.Core.Builder;
using Chatter.CQRS;
using Chatter.IntegrationEventRelay.Core.Configuration;
using Chatter.IntegrationEventRelay.Core.Mapping;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using System.Diagnostics.CodeAnalysis;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

namespace Chatter.IntegrationEventRelay.Cdc.Extensions;

public static class IntegrationEventRelayBuilderExtensions
{
	/// <summary>
	/// The mapping setting naming the capture instance to read. Default <c>&lt;TableSchema&gt;_&lt;TableName&gt;</c>, SQL Server's default name.
	/// </summary>
	public const string CaptureInstanceKey = "CaptureInstance";

	/// <summary>
	/// The mapping setting naming the schema of the mapping's table. Default <c>dbo</c>.
	/// </summary>
	public const string TableSchemaKey = "TableSchema";

	private const string DefaultTableSchema = "dbo";
	private const int MaxNameLength = 128;
	private const int MaxCaptureInstanceLength = 100; // sys.sp_cdc_enable_table's limit

	/// <summary>
	/// Captures changes with SQL Server Change Data Capture for every mapping whose source is of type "Cdc". Each capture
	/// instance gets a poll loop; its checkpoints are stored in the source database, in the relay's
	/// <see cref="EventMappingConfiguration.Schema"/>.
	/// </summary>
	/// <param name="configure">Optional. Adjusts the options of every CDC source after they're read from configuration.</param>
	/// <remarks>
	/// Mappings can set <c>CaptureInstance</c> and <c>TableSchema</c>. Source event types need a public parameterless
	/// constructor; captured columns set the properties of the same name. Integration events are published outside any
	/// receive transaction, so Chatter's outbox isn't supported.
	/// </remarks>
	public static IIntegrationEventRelayBuilder UseCdcChangeSource(this IIntegrationEventRelayBuilder builder, Action<CdcSourceOptions>? configure = null)
		=> builder.AddCdcChangeSource(null, configure);

	/// <summary>
	/// As <see cref="UseCdcChangeSource(IIntegrationEventRelayBuilder, Action{CdcSourceOptions}?)"/>, with JSON metadata for
	/// source event types.
	/// </summary>
	/// <param name="sourceEventJson">
	/// JSON metadata for the source event types, such as a <c>JsonSerializerContext</c>. A source with the <c>ParkRow</c>
	/// error policy stores parked rows as JSON, so under Native AOT, or with reflection-based serialization off, it must
	/// cover every source event type such a source captures.
	/// </param>
	public static IIntegrationEventRelayBuilder UseCdcChangeSource(this IIntegrationEventRelayBuilder builder, IJsonTypeInfoResolver sourceEventJson, Action<CdcSourceOptions>? configure = null)
		=> builder.AddCdcChangeSource(sourceEventJson ?? throw new ArgumentNullException(nameof(sourceEventJson)), configure);

	[UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "Only mappings added by the AddIntegrationEventRelay overloads that scan, which require unreferenced code, lack a SourceEventType.")]
	[UnconditionalSuppressMessage("AOT", "IL3050", Justification = "As above, for dynamic code.")]
	private static IIntegrationEventRelayBuilder AddCdcChangeSource(this IIntegrationEventRelayBuilder builder, IJsonTypeInfoResolver? sourceEventJson, Action<CdcSourceOptions>? configure)
	{
		var configuration = builder.Configuration;
		var json = CdcJson.Create(sourceEventJson);
		var mappings = configuration.GetMappingsForSourceType(CdcChangeSource.SourceType).ToList();
		if (mappings.Count > 0)
			_ = SqlIdentifier.Quote(configuration.Schema); // fail now, not when the first poller starts

		var sourceNames = mappings.Select(EventMappingConfiguration.GetSourceName)
			.Concat(configuration.Sources.Where(s => string.Equals(s.Value.Type, CdcChangeSource.SourceType, StringComparison.OrdinalIgnoreCase)).Select(s => s.Key))
			.Distinct(StringComparer.OrdinalIgnoreCase);
		foreach (var sourceName in sourceNames)
			builder.Services.AddSingleton<IChangeSource>(new CdcChangeSource(sourceName, GetOptions(configuration, sourceName, configure).ErrorPolicy));

		builder.Services.TryAddSingleton(TimeProvider.System);
		builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<Microsoft.Extensions.Hosting.IHostedService, CdcPollerService>());

		var targets = mappings.Select(m => GetTarget(configuration, m)).ToList();
		RejectIndistinguishableCaptures(targets);

		foreach (var target in targets.GroupBy(t => (t.SourceName.ToUpperInvariant(), t.CaptureInstance.ToUpperInvariant())))
		{
			var first = target.First();
			var conflicts = target.Select(t => (t.SourceEventType, t.ConnectionString, Table: t.Table.ToString().ToUpperInvariant())).Distinct().ToList();
			if (conflicts.Count > 1)
				throw new ArgumentException($"Capture instance '{first.CaptureInstance}' of CDC source '{first.SourceName}' is mapped with more than one source event type, table or connection string " +
					$"({string.Join("; ", target.Select(t => $"'{t.SourceEventType.FullName}' from table '{t.Table}'"))}). Map each capture instance to one source event type.");

			var sourceEventType = first.SourceEventType;
			var options = GetOptions(configuration, first.SourceName, configure);
			var capture = new CdcCapture(first.SourceName, first.CaptureInstance, first.Table, sourceEventType, options);
			var connectionString = first.ConnectionString;
			var schema = configuration.Schema;

			if (options.ErrorPolicy == CdcErrorPolicy.ParkRow)
				CheckJson(json, sourceEventType, first.SourceName);

			builder.Services.AddSingleton(new CdcMigrationTarget(connectionString, schema, first.TableSchema, first.Table.Name, first.CaptureInstance));
			if (first.SourceEvent is { } source)
				source.Accept(new PollerRegistrar(builder.Services, capture, connectionString, schema, json));
			else
				AddScannedPoller(builder.Services, capture, connectionString, schema, json);
		}

		return builder;
	}

	/// <summary>
	/// The processor picks a change's mappings by source, source event type, table name and database, where a mapping
	/// that names no database matches any. So two capture instances of one source with the same source event type and
	/// table name, whose mappings name the same database or leave either unnamed (for example dbo.Orders and
	/// archive.Orders, or one table in two databases without DatabaseName), would each publish the other's mappings.
	/// </summary>
	private sealed class PollerRegistrar(IServiceCollection services, CdcCapture capture, string connectionString, string schema, JsonSerializerOptions json) : ISourceEventTypeVisitor
	{
		public void Visit<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicProperties)] TSource>() where TSource : class, IMessage, new()
			=> services.AddSingleton<ICdcCapturePoller>(sp => new CdcCapturePoller<TSource>(capture, new SqlCdcQueries(connectionString), new SqlCheckpointStore(connectionString, schema),
				new SqlParkedChangeStore(connectionString, schema), new SqlAppLockLeaseFactory(connectionString), sp.GetRequiredService<IServiceScopeFactory>(), sp.GetRequiredService<TimeProvider>(),
				sp.GetRequiredService<ILogger<CdcCapturePoller<TSource>>>(), json));
	}

	[RequiresUnreferencedCode("Closes the poller over a scanned source event type.")]
	[RequiresDynamicCode("Closes the poller over a scanned source event type.")]
	private static void AddScannedPoller(IServiceCollection services, CdcCapture capture, string connectionString, string schema, JsonSerializerOptions json)
	{
		var sourceEventType = capture.SourceEventType;
		if (sourceEventType.IsAbstract || sourceEventType.GetConstructor(Type.EmptyTypes) is null)
			throw new ArgumentException($"Source event type '{sourceEventType.FullName}' is captured by CDC, so it must be a concrete class with a public parameterless constructor.");

		var pollerType = typeof(CdcCapturePoller<>).MakeGenericType(sourceEventType);
		services.AddSingleton(sp => (ICdcCapturePoller)ActivatorUtilities.CreateInstance(sp, pollerType,
			capture, (ICdcQueries)new SqlCdcQueries(connectionString), (ICdcCheckpointStore)new SqlCheckpointStore(connectionString, schema), (ICdcParkedChangeStore)new SqlParkedChangeStore(connectionString, schema), (ICdcLeaseFactory)new SqlAppLockLeaseFactory(connectionString), json));
	}

	private static void CheckJson(JsonSerializerOptions json, Type sourceEventType, string sourceName)
	{
		try
		{
			_ = json.GetTypeInfo(sourceEventType);
		}
		catch (NotSupportedException e)
		{
			throw new ArgumentException($"CDC source '{sourceName}' parks rows as JSON, but there's no JSON metadata for source event type '{sourceEventType.FullName}'. " +
				"Pass a JsonSerializerContext that declares it to UseCdcChangeSource.", e);
		}
	}

	private static void RejectIndistinguishableCaptures(IEnumerable<CaptureTarget> targets)
	{
		foreach (var group in targets.GroupBy(t => (Source: t.SourceName.ToUpperInvariant(), t.SourceEventType, Table: t.Table.Name.ToUpperInvariant())))
		{
			var list = group.ToList();
			for (var i = 0; i < list.Count; i++)
			{
				for (var j = i + 1; j < list.Count; j++)
				{
					var (a, b) = (list[i], list[j]);
					var sameCapture = string.Equals(a.CaptureInstance, b.CaptureInstance, StringComparison.OrdinalIgnoreCase);
					var databasesOverlap = a.MappingDatabase is null || b.MappingDatabase is null || string.Equals(a.MappingDatabase, b.MappingDatabase, StringComparison.OrdinalIgnoreCase);
					if (!sameCapture && databasesOverlap)
						throw new ArgumentException($"Capture instances '{a.CaptureInstance}' and '{b.CaptureInstance}' of CDC source '{a.SourceName}' capture tables named '{a.Table.Name}' into the same source event type, " +
							"so their changes couldn't be told apart when picking mappings. Use a separate source event type or source for each, or name each mapping's DatabaseName if they're in different databases.");
				}
			}
		}
	}

	private static CdcSourceOptions GetOptions(EventMappingConfiguration configuration, string sourceName, Action<CdcSourceOptions>? configure)
	{
		var options = new CdcSourceOptions();
		if (configuration.Sources.TryGetValue(sourceName, out var source) && source.Section is { } section)
			section.Bind(options);
		configure?.Invoke(options);

		var problems = options.Validate().ToList();
		if (problems.Count > 0)
			throw new ArgumentException($"CDC source '{sourceName}' is misconfigured: {string.Join(" ", problems)}");

		return options;
	}

	private static CaptureTarget GetTarget(EventMappingConfiguration configuration, EventMappingConfigurationItem mapping)
	{
		var sourceName = EventMappingConfiguration.GetSourceName(mapping);
		var sourceEventType = mapping.SourceEventType ?? throw new ArgumentNullException(nameof(EventMappingConfigurationItem.SourceEventType), "A source event type is required.");

		if (string.IsNullOrWhiteSpace(mapping.TableName))
			throw new ArgumentNullException(nameof(mapping.TableName), $"A table is required to capture changes for source event type '{mapping.SourceEventTypeName}'.");

		var connectionString = configuration.GetConnectionString(mapping);
		if (string.IsNullOrWhiteSpace(connectionString))
			throw new ArgumentNullException(nameof(connectionString), $"A connection string is required to capture changes to table '{mapping.TableName}'. " +
				$"Set 'ConnectionString' on {nameof(EventMappingConfigurationItem)}, its source or {nameof(EventMappingConfiguration)}");

		// A mapping's DatabaseName is the database CDC reads, as it's the database its changes are labelled with
		var databaseName = string.IsNullOrWhiteSpace(mapping.DatabaseName) ? new SqlConnectionStringBuilder(connectionString).InitialCatalog : mapping.DatabaseName;
		var connection = new SqlConnectionStringBuilder(connectionString);
		if (!string.IsNullOrWhiteSpace(mapping.DatabaseName) && !string.Equals(connection.InitialCatalog, mapping.DatabaseName, StringComparison.OrdinalIgnoreCase))
		{
			connection.InitialCatalog = mapping.DatabaseName;
			connectionString = connection.ConnectionString;
		}
		var tableSchema = mapping.Section?[TableSchemaKey] is { Length: > 0 } schema ? schema : DefaultTableSchema;
		var captureInstance = mapping.Section?[CaptureInstanceKey] is { Length: > 0 } instance ? instance : $"{tableSchema}_{mapping.TableName}";

		// The relay's tables store the source name as nvarchar(128); a longer one would only fail when saving a checkpoint,
		// after the batch was published, so the same batch would be republished forever. SQL Server allows capture
		// instance names of up to 100 characters.
		if (sourceName.Length > MaxNameLength)
			throw new ArgumentException($"CDC source name '{sourceName}' is longer than {MaxNameLength} characters.");
		if (captureInstance.Length > MaxCaptureInstanceLength)
			throw new ArgumentException($"Capture instance name '{captureInstance}' is longer than {MaxCaptureInstanceLength} characters, SQL Server's limit for capture instances; set a shorter '{CaptureInstanceKey}' on the mapping.");

		return new CaptureTarget(sourceName, captureInstance, sourceEventType, mapping.GetSourceEvent(), connectionString, tableSchema, string.IsNullOrWhiteSpace(mapping.DatabaseName) ? null : mapping.DatabaseName,
			new SourceTable(mapping.TableName, tableSchema, string.IsNullOrWhiteSpace(databaseName) ? null : databaseName));
	}

	/// <param name="MappingDatabase">The mapping's own DatabaseName, as the processor matches it; null when it names none.</param>
	private sealed record CaptureTarget(string SourceName, string CaptureInstance, Type SourceEventType, SourceEventType? SourceEvent, string ConnectionString, string TableSchema, string? MappingDatabase, SourceTable Table);
}

using Chatter.CQRS;
using Chatter.CQRS.DependencyInjection;
using Chatter.CQRS.Events;
using Chatter.IntegrationEventRelay.Core.Builder;
using Chatter.IntegrationEventRelay.Core.Configuration;
using Chatter.IntegrationEventRelay.Core.Mapping;
using Chatter.IntegrationEventRelay.Core.Processing;
using Chatter.IntegrationEventRelay.Core.Publishing;
using Chatter.IntegrationEventRelay.Core.Validation;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using System.Diagnostics.CodeAnalysis;

namespace Chatter.IntegrationEventRelay.Core.Extensions;

public static class ChatterBuilderExtensions
{
	/// <summary>
	/// Adds the integration event relay: mapping configuration, mappers, the row change processor and the publisher.
	/// Add a change source next, for example <c>.UseServiceBrokerChangeSource()</c>.
	/// </summary>
	/// <remarks>Finds the mapped types and their mappers by scanning assemblies. For trimming or Native AOT, use the overload that takes <see cref="IntegrationEventMappers"/>.</remarks>
	[RequiresUnreferencedCode(ScanMessage)]
	[RequiresDynamicCode(ScanMessage)]
	public static IIntegrationEventRelayBuilder AddIntegrationEventRelay(this IChatterBuilder builder, EventMappingConfiguration eventMappingConfig)
	{
		_ = eventMappingConfig ?? throw new ArgumentNullException(nameof(eventMappingConfig));

		var assemblies = builder.AssemblySourceFilter.Apply();
		var wiredMapperInterfaces = new HashSet<Type>();

		return builder.AddRelay(eventMappingConfig, map =>
		{
			map.IntegrationEventType = map.IntegrationEventTypeName?.GetTypeFromString(assemblies);
			map.SourceEventType = map.SourceEventTypeName?.GetTypeFromString(assemblies);
			CheckTypes(map, eventMappingConfig);

			var mapperInterface = MappingStartupCheck.GetMapperInterface(map.SourceChangeType);
			if (wiredMapperInterfaces.Add(mapperInterface.MakeGenericType(map.SourceEventType!, map.IntegrationEventType!)))
				builder.WireSourceToIntegrationEventMappers(mapperInterface, map);

			return CreateEventMapping(map.SourceEventType!, map.IntegrationEventType!);
		});
	}

	/// <summary>
	/// Adds the integration event relay with the mappers in <paramref name="mappers"/>, without scanning assemblies.
	/// Each mapping's source and integration event type names must name types registered there.
	/// </summary>
	public static IIntegrationEventRelayBuilder AddIntegrationEventRelay(this IChatterBuilder builder, EventMappingConfiguration eventMappingConfig, Action<IntegrationEventMappers> mappers)
	{
		_ = eventMappingConfig ?? throw new ArgumentNullException(nameof(eventMappingConfig));
		_ = mappers ?? throw new ArgumentNullException(nameof(mappers));

		var registered = new IntegrationEventMappers();
		mappers(registered);
		foreach (var mapper in registered.Mappers)
			builder.Services.Add(mapper);

		var types = registered.Mappings.SelectMany(m => new[] { m.SourceType, m.IntegrationEventType }).Distinct().ToList();

		return builder.AddRelay(eventMappingConfig, map =>
		{
			map.IntegrationEventType = map.IntegrationEventTypeName?.FindType(types);
			map.SourceEventType = map.SourceEventTypeName?.FindType(types);
			CheckTypes(map, eventMappingConfig);

			return registered.Mappings.FirstOrDefault(m => m.SourceType == map.SourceEventType && m.IntegrationEventType == map.IntegrationEventType)
				?? throw new ArgumentException($"No mapper from '{map.SourceEventType!.FullName}' to '{map.IntegrationEventType!.FullName}' is registered for mapping to table '{map.TableName}'. Register one with {nameof(IntegrationEventMappers.Add)}.", nameof(mappers));
		});
	}

	/// <summary>
	/// Adds the integration event relay, binding its configuration from <paramref name="sectionName"/>.
	/// </summary>
	/// <remarks>Finds the mapped types and their mappers by scanning assemblies. For trimming or Native AOT, use the overload that takes <see cref="IntegrationEventMappers"/>.</remarks>
	[RequiresUnreferencedCode(ScanMessage)]
	[RequiresDynamicCode(ScanMessage)]
	public static IIntegrationEventRelayBuilder AddIntegrationEventRelay(this IChatterBuilder builder, string sectionName = "IntegrationEventRelay")
		=> builder.AddIntegrationEventRelay(builder.BindConfiguration(sectionName));

	/// <summary>
	/// Adds the integration event relay with the mappers in <paramref name="mappers"/>, binding its configuration from
	/// <paramref name="sectionName"/>.
	/// </summary>
	public static IIntegrationEventRelayBuilder AddIntegrationEventRelay(this IChatterBuilder builder, Action<IntegrationEventMappers> mappers, string sectionName = "IntegrationEventRelay")
		=> builder.AddIntegrationEventRelay(builder.BindConfiguration(sectionName), mappers);

	private const string ScanMessage = "Scans assemblies for mapped types and mappers. Use the overload that takes IntegrationEventMappers instead.";

	private static IIntegrationEventRelayBuilder AddRelay(this IChatterBuilder builder, EventMappingConfiguration eventMappingConfig, Func<EventMappingConfigurationItem, EventMapping> resolve)
	{
		builder.Services.AddSingleton(eventMappingConfig);
		builder.Services.TryAddScoped<IIntegrationEventPublisher, BrokeredIntegrationEventPublisher>();
		builder.Services.TryAdd(ServiceDescriptor.Scoped(typeof(IRowChangeProcessor<>), typeof(RowChangeProcessor<>)));
		builder.Services.TryAddEnumerable(ServiceDescriptor.Transient<IRelayStartupCheck, MappingStartupCheck>());
		builder.Services.AddHostedService<StartupValidationService>();

		foreach (var map in eventMappingConfig.Mappings ?? new List<EventMappingConfigurationItem>())
		{
			var mapping = resolve(map);
			map.EventMapping = mapping;
			mapping.AddInvoker(builder.Services);
		}

		return new IntegrationEventRelayBuilder(builder, eventMappingConfig);
	}

	private static void CheckTypes(EventMappingConfigurationItem map, EventMappingConfiguration eventMappingConfig)
	{
		_ = map.SourceEventType ?? throw new ArgumentNullException(nameof(map.SourceEventType), $"No type found for {nameof(map.SourceEventTypeName)} '{map.SourceEventTypeName}' for mapping to table '{map.TableName}'");
		_ = map.IntegrationEventType ?? throw new ArgumentNullException(nameof(map.IntegrationEventType), $"No type found for {nameof(map.IntegrationEventTypeName)} '{map.IntegrationEventTypeName}' for mapping to table '{map.TableName}'");

		if (!map.SourceEventType.IsClass)
			throw new ArgumentException($"Source event type '{map.SourceEventType.FullName}' must be a class.", nameof(eventMappingConfig));
		if (!map.IntegrationEventType.IsClass || !typeof(IEvent).IsAssignableFrom(map.IntegrationEventType))
			throw new ArgumentException($"Integration event type '{map.IntegrationEventType.FullName}' must be a class that implements {nameof(IEvent)}.", nameof(eventMappingConfig));
	}

	[RequiresUnreferencedCode(ScanMessage)]
	[RequiresDynamicCode(ScanMessage)]
	internal static EventMapping CreateEventMapping(Type sourceType, Type integrationEventType)
	{
		var source = typeof(IMessage).IsAssignableFrom(sourceType) && !sourceType.IsAbstract && sourceType.GetConstructor(Type.EmptyTypes) is not null
			? (SourceEventType)Activator.CreateInstance(typeof(SourceEventType<>).MakeGenericType(sourceType))!
			: null;
		return (EventMapping)Activator.CreateInstance(typeof(EventMapping<,>).MakeGenericType(sourceType, integrationEventType), source)!;
	}

	private static EventMappingConfiguration BindConfiguration(this IChatterBuilder builder, string sectionName)
	{
		var section = builder.Configuration.GetSection(sectionName);
		var eventMappingConfig = new EventMappingConfiguration();
		section.Bind(eventMappingConfig);

		foreach (var (name, source) in eventMappingConfig.Sources)
			source.Section = section.GetSection(nameof(EventMappingConfiguration.Sources)).GetSection(name);

		// The binder fills Mappings from the section's children in the same order
		var mappingSections = section.GetSection(nameof(EventMappingConfiguration.Mappings)).GetChildren();
		foreach (var (mapping, mappingSection) in (eventMappingConfig.Mappings ?? Enumerable.Empty<EventMappingConfigurationItem>()).Zip(mappingSections))
			mapping.Section = mappingSection;

		return eventMappingConfig;
	}

	[RequiresUnreferencedCode(ScanMessage)]
	[RequiresDynamicCode(ScanMessage)]
	public static IChatterBuilder WireSourceToIntegrationEventMappers(this IChatterBuilder builder, Type openSourceToIntegrationEventMapperType, EventMappingConfigurationItem map)
	{
		_ = map ?? throw new ArgumentNullException(nameof(map), "A source to integration event mapping is required.");
		_ = builder.AssemblySourceFilter ?? throw new ArgumentNullException(nameof(builder.AssemblySourceFilter), "An assembly source builder is required.");
		_ = map.SourceEventType ?? throw new ArgumentNullException(nameof(map.SourceEventType), "A source event type is required.");
		_ = map.IntegrationEventType ?? throw new ArgumentNullException(nameof(map.IntegrationEventType), "An integration event type is required.");

		var assemblies = builder.AssemblySourceFilter.Apply();

		var closeSourceToIntegrationEventMapperType = openSourceToIntegrationEventMapperType.MakeGenericType(map.SourceEventType, map.IntegrationEventType);

		builder.Services.Scan(s =>
			s.FromAssemblies(assemblies)
				// publicOnly: false keeps internal mappers discoverable (Scrutor 3.x ignored its public-only default; newer versions enforce it)
				.AddClasses(c => c.AssignableTo(closeSourceToIntegrationEventMapperType), publicOnly: false)
				.UsingRegistrationStrategy(Scrutor.RegistrationStrategy.Append)
				// Only the requested interface: a mapper implementing several operations is scanned once per operation
				.As(closeSourceToIntegrationEventMapperType)
				.WithTransientLifetime());

		return builder;
	}
}

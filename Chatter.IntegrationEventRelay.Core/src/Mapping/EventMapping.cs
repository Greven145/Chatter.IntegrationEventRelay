using Chatter.CQRS.Events;
using Chatter.IntegrationEventRelay.Core.Abstractions;
using Chatter.IntegrationEventRelay.Core.Processing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Chatter.IntegrationEventRelay.Core.Mapping;

/// <summary>
/// A source and integration event type pair, closed at compile time or, when scanning, by reflection.
/// </summary>
internal abstract class EventMapping
{
	public abstract Type SourceType { get; }

	public abstract Type IntegrationEventType { get; }

	/// <summary>Null when the source type has no <see cref="Mapping.SourceEventType"/>, which only scanning allows.</summary>
	public abstract SourceEventType? Source { get; }

	public abstract void AddInvoker(IServiceCollection services);

	public abstract int CountMappers(IServiceProvider services, RowOperation operation);
}

internal sealed class EventMapping<TSource, TIntegrationEvent>(SourceEventType? source) : EventMapping
	where TSource : class
	where TIntegrationEvent : class, IEvent
{
	public override Type SourceType => typeof(TSource);

	public override Type IntegrationEventType => typeof(TIntegrationEvent);

	public override SourceEventType? Source => source;

	public override void AddInvoker(IServiceCollection services)
		=> services.TryAddEnumerable(ServiceDescriptor.Scoped<IMappingInvoker<TSource>, MappingInvoker<TSource, TIntegrationEvent>>());

	public override int CountMappers(IServiceProvider services, RowOperation operation) => operation switch
	{
		RowOperation.Insert => services.GetServices<IMapSourceInsertToIntegrationEvent<TSource, TIntegrationEvent>>().Count(),
		RowOperation.Update => services.GetServices<IMapSourceUpdateToIntegrationEvent<TSource, TIntegrationEvent>>().Count(),
		RowOperation.Delete => services.GetServices<IMapSourceDeleteToIntegrationEvent<TSource, TIntegrationEvent>>().Count(),
		_ => throw new ArgumentOutOfRangeException(nameof(operation), operation, "Unknown row operation")
	};
}

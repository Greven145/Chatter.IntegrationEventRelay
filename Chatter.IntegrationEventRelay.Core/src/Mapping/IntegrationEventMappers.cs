using Chatter.CQRS;
using Chatter.CQRS.Events;
using Microsoft.Extensions.DependencyInjection;
using System.Diagnostics.CodeAnalysis;

namespace Chatter.IntegrationEventRelay.Core.Mapping;

/// <summary>
/// The mappers a relay uses, registered in code. Mappings in configuration name their source and integration event
/// types, which must be types registered here.
/// </summary>
public sealed class IntegrationEventMappers
{
	private readonly List<EventMapping> _mappings = new();
	private readonly List<ServiceDescriptor> _mappers = new();

	internal IReadOnlyList<EventMapping> Mappings => _mappings;

	internal IReadOnlyList<ServiceDescriptor> Mappers => _mappers;

	/// <summary>
	/// Adds <typeparamref name="TMapper"/> for every mapper interface it implements from <typeparamref name="TSource"/>
	/// to <typeparamref name="TIntegrationEvent"/>.
	/// </summary>
	/// <exception cref="ArgumentException"><typeparamref name="TMapper"/> implements none of them.</exception>
	public IntegrationEventMappers Add<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicProperties)] TSource, TIntegrationEvent,
		[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TMapper>()
		where TSource : class, IMessage, new()
		where TIntegrationEvent : class, IEvent
		where TMapper : class
	{
		var interfaces = new[]
		{
			typeof(IMapSourceInsertToIntegrationEvent<TSource, TIntegrationEvent>),
			typeof(IMapSourceUpdateToIntegrationEvent<TSource, TIntegrationEvent>),
			typeof(IMapSourceDeleteToIntegrationEvent<TSource, TIntegrationEvent>)
		}.Where(i => i.IsAssignableFrom(typeof(TMapper))).ToList();

		if (interfaces.Count == 0)
			throw new ArgumentException($"Mapper '{typeof(TMapper).FullName}' implements no mapper interface from '{typeof(TSource).FullName}' to '{typeof(TIntegrationEvent).FullName}'.", nameof(TMapper));

		foreach (var i in interfaces)
			_mappers.Add(ServiceDescriptor.Transient(i, typeof(TMapper)));

		if (!_mappings.Any(m => m.SourceType == typeof(TSource) && m.IntegrationEventType == typeof(TIntegrationEvent)))
			_mappings.Add(new EventMapping<TSource, TIntegrationEvent>(new SourceEventType<TSource>()));

		return this;
	}
}

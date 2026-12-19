using Chatter.CQRS;
using System.Diagnostics.CodeAnalysis;

namespace Chatter.IntegrationEventRelay.Core.Mapping;

/// <summary>
/// A source event type known at compile time. Change sources call <see cref="Accept"/> to close their generic services
/// over it without reflection.
/// </summary>
public abstract class SourceEventType
{
	private protected SourceEventType()
	{
	}

	public abstract Type Type { get; }

	public abstract void Accept(ISourceEventTypeVisitor visitor);
}

/// <summary>
/// Receives a <see cref="SourceEventType"/> as a type argument.
/// </summary>
public interface ISourceEventTypeVisitor
{
	void Visit<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicProperties)] TSource>() where TSource : class, IMessage, new();
}

internal sealed class SourceEventType<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicProperties)] TSource> : SourceEventType
	where TSource : class, IMessage, new()
{
	public override Type Type => typeof(TSource);

	public override void Accept(ISourceEventTypeVisitor visitor) => visitor.Visit<TSource>();
}

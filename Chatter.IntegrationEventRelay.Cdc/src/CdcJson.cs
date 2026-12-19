using System.Diagnostics.CodeAnalysis;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;

namespace Chatter.IntegrationEventRelay.Cdc;

/// <summary>
/// JSON for row keys and parked payloads. Uses source-generated metadata, then <c>sourceEvents</c>, then, when
/// reflection-based serialization is on, reflection.
/// </summary>
internal static class CdcJson
{
	/// <summary>For row keys: values of the CLR types SQL Server columns read as.</summary>
	public static readonly JsonSerializerOptions Keys = Create(null);

	[UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "The reflection resolver is used only when reflection-based serialization is on, which trimmed and Native AOT apps turn off.")]
	[UnconditionalSuppressMessage("AOT", "IL3050", Justification = "As above.")]
	public static JsonSerializerOptions Create(IJsonTypeInfoResolver? sourceEvents)
	{
		var resolvers = new List<IJsonTypeInfoResolver> { CdcJsonContext.Default };
		if (sourceEvents is not null)
			resolvers.Add(sourceEvents);
		if (JsonSerializer.IsReflectionEnabledByDefault)
			resolvers.Add(new DefaultJsonTypeInfoResolver());

		var options = new JsonSerializerOptions { TypeInfoResolver = JsonTypeInfoResolver.Combine(resolvers.ToArray()) };
		options.MakeReadOnly();
		return options;
	}
}

[JsonSerializable(typeof(object[]))]
[JsonSerializable(typeof(JsonObject))]
[JsonSerializable(typeof(bool))]
[JsonSerializable(typeof(byte))]
[JsonSerializable(typeof(short))]
[JsonSerializable(typeof(int))]
[JsonSerializable(typeof(long))]
[JsonSerializable(typeof(float))]
[JsonSerializable(typeof(double))]
[JsonSerializable(typeof(decimal))]
[JsonSerializable(typeof(string))]
[JsonSerializable(typeof(char))]
[JsonSerializable(typeof(Guid))]
[JsonSerializable(typeof(DateTime))]
[JsonSerializable(typeof(DateTimeOffset))]
[JsonSerializable(typeof(TimeSpan))]
[JsonSerializable(typeof(byte[]))]
internal partial class CdcJsonContext : JsonSerializerContext
{
}

using Chatter.CQRS.DependencyInjection;
using Chatter.CQRS.Events;
using Chatter.IntegrationEventRelay.Core.Abstractions;
using Chatter.IntegrationEventRelay.Core.Configuration;
using Chatter.IntegrationEventRelay.Core.Extensions;
using Chatter.IntegrationEventRelay.Core.Mapping;
using Chatter.IntegrationEventRelay.Core.Processing;
using Chatter.IntegrationEventRelay.Core.Tests.TestContext;
using Chatter.IntegrationEventRelay.Core.Tests.TestContext.Chatter.Cqrs;
using Chatter.IntegrationEventRelay.Core.Tests.TestContext.Common;
using Chatter.IntegrationEventRelay.Core.Tests.TestContext.Core.Configuration;
using Microsoft.Extensions.DependencyInjection;
using System;
using System.Linq;
using System.Threading.Tasks;
using Xunit;

namespace Chatter.IntegrationEventRelay.Core.Tests.Extensions.UsingChatterBuilderExtensions
{
    public class WhenAddingIntegrationEventRelayWithMappers : MockContext
    {
        private readonly IChatterBuilder _builder;

        public WhenAddingIntegrationEventRelayWithMappers()
        {
            // The assembly source holds the types, so a test that resolves them proves the lookup didn't scan it
            var assembly = Context.Common().Assembly
                .WithTypes(typeof(FakeSourceEvent), typeof(FakeEvent), typeof(OtherFakeSourceEvent), typeof(OtherFakeEvent)).Mock;
            _builder = Context.Cqrs().ChatterBuilder
                .WithAssemblySourceFilter(Context.Cqrs().AssemblySourceFilter.WithAssemblySource(assembly).Mock).Mock;
        }

        [Fact]
        public void MustRegisterTheMapperForEveryInterfaceItImplementsForThePair()
        {
            _builder.AddIntegrationEventRelay(Configuration(), m => m.Add<FakeSourceEvent, FakeEvent, UpdateAndDeleteMapper>());

            Assert.Single(_builder.Services.GetServiceDescriptorsByServiceType(typeof(IMapSourceUpdateToIntegrationEvent<FakeSourceEvent, FakeEvent>)), sd => sd.ImplementationType == typeof(UpdateAndDeleteMapper));
            Assert.Single(_builder.Services.GetServiceDescriptorsByServiceType(typeof(IMapSourceDeleteToIntegrationEvent<FakeSourceEvent, FakeEvent>)), sd => sd.ImplementationType == typeof(UpdateAndDeleteMapper));
            Assert.Empty(_builder.Services.GetServiceDescriptorsByServiceType(typeof(IMapSourceInsertToIntegrationEvent<FakeSourceEvent, FakeEvent>)));
        }

        [Fact]
        public void MustRegisterTheMappingInvokerForAMappedPair()
        {
            _builder.AddIntegrationEventRelay(Configuration(Item<FakeSourceEvent, FakeEvent>()), m => m.Add<FakeSourceEvent, FakeEvent, UpdateAndDeleteMapper>());

            Assert.Single(_builder.Services.GetServiceDescriptorsByServiceType(typeof(IMappingInvoker<FakeSourceEvent>)), sd => sd.ImplementationType == typeof(MappingInvoker<FakeSourceEvent, FakeEvent>));
        }

        [Fact]
        public void MustResolveTypeNamesToRegisteredTypesAndExposeTheSourceEventType()
        {
            var item = Item<FakeSourceEvent, FakeEvent>();

            _builder.AddIntegrationEventRelay(Configuration(item), m => m.Add<FakeSourceEvent, FakeEvent, UpdateAndDeleteMapper>());

            Assert.Equal(typeof(FakeSourceEvent), item.SourceEventType);
            Assert.Equal(typeof(FakeEvent), item.IntegrationEventType);
            Assert.Equal(typeof(FakeSourceEvent), item.GetSourceEvent()?.Type);
        }

        [Fact]
        public void MustNotFindATypeThatWasNotRegistered()
        {
            var item = Item<OtherFakeSourceEvent, FakeEvent>();

            Assert.Throws<ArgumentNullException>(() => _builder.AddIntegrationEventRelay(Configuration(item), m => m.Add<FakeSourceEvent, FakeEvent, UpdateAndDeleteMapper>()));
        }

        [Fact]
        public void MustThrowWhenNoMapperIsRegisteredForThePair()
        {
            var item = Item<FakeSourceEvent, OtherFakeEvent>();

            var e = Assert.Throws<ArgumentException>(() => _builder.AddIntegrationEventRelay(Configuration(item), m => m
                .Add<FakeSourceEvent, FakeEvent, UpdateAndDeleteMapper>()
                .Add<OtherFakeSourceEvent, OtherFakeEvent, OtherMapper>()));
            Assert.Contains("No mapper", e.Message);
        }

        [Fact]
        public void MustRefuseAMapperThatImplementsNoInterfaceForThePair()
            => Assert.Throws<ArgumentException>(() => new IntegrationEventMappers().Add<FakeSourceEvent, FakeEvent, OtherMapper>());

        [Fact]
        public void MustExposeTheSourceEventTypeOfAScannedMessageWithAParameterlessConstructor()
        {
            var item = Item<FakeSourceEvent, FakeEvent>();

            _builder.AddIntegrationEventRelay(Configuration(item));

            Assert.Equal(typeof(FakeSourceEvent), item.GetSourceEvent()?.Type);
        }

        private EventMappingConfiguration Configuration(params EventMappingConfigurationItem[] items)
            => Context.Configuration().EventMappingConfiguration.WithMappings(items).Mock;

        private EventMappingConfigurationItem Item<TSource, TEvent>()
        {
            var item = Context.Configuration().EventMappingConfigurationItem
                .WithSourceEventType(typeof(TSource))
                .WithIntegrationEventType(typeof(TEvent))
                .WithChangeType(RowOperation.Update)
                .Mock;
            item.SourceEventType = null;
            item.IntegrationEventType = null;
            return item;
        }

        private class FakeSourceEvent : ISourceEvent { }
        private class OtherFakeSourceEvent : ISourceEvent { }
        private class FakeEvent : IEvent { }
        private class OtherFakeEvent : IEvent { }

        private class UpdateAndDeleteMapper : IMapSourceUpdateToIntegrationEvent<FakeSourceEvent, FakeEvent>, IMapSourceDeleteToIntegrationEvent<FakeSourceEvent, FakeEvent>
        {
            public Task<FakeEvent> MapAsync(MappingData<FakeSourceEvent> mappingData, RelayContext context, EventMappingConfigurationItem mappingConfig) => Task.FromResult(new FakeEvent());
        }

        private class OtherMapper : IMapSourceUpdateToIntegrationEvent<OtherFakeSourceEvent, OtherFakeEvent>
        {
            public Task<OtherFakeEvent> MapAsync(MappingData<OtherFakeSourceEvent> mappingData, RelayContext context, EventMappingConfigurationItem mappingConfig) => Task.FromResult(new OtherFakeEvent());
        }
    }
}

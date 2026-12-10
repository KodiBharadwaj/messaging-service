package com.messaging.service.api;

import java.util.EnumMap;
import java.util.List;
import java.util.Map;

import com.messaging.service.core.BrokerAdapter;
import com.messaging.service.core.BrokerPublisher;
import com.messaging.service.core.BrokerRegistry;
import com.messaging.service.core.MessageCodec;
import com.messaging.service.model.Message;
import com.messaging.service.properties.BrokerType;

/**
 * Publishes to a destination on whichever broker it is configured. Same call for Artemis and RabbitMQ.
 * A destination can be written {@code queue} or {@code brokerName:queue}.
 */
public class MessagePublisher {
    private final BrokerRegistry registry;
    private final Map<BrokerType, BrokerAdapter> adapters = new EnumMap<>(BrokerType.class);
    private final MessageCodec codec;

    public MessagePublisher(BrokerRegistry registry, List<BrokerAdapter> adapters, MessageCodec codec) {
        this.registry = registry;
        this.codec = codec;
        adapters.forEach(a -> this.adapters.put(a.type(), a));
    }

    public void publish(String destination, Object payload) {
        publish(destination, payload, Map.of());
    }

    public void publish(String destination, Object payload, Map<String, Object> headers) {
        BrokerRegistry.Target target = registry.resolve(destination);
        BrokerAdapter adapter = adapters.get(target.broker().brokerType());
        if (adapter == null) {
            throw new IllegalStateException("Broker '" + target.broker().getName() + "' is type "
                    + target.broker().brokerType() + " but its client library is not on the classpath");
        }
        BrokerPublisher publisher = adapter.publisher(target.broker());
        publisher.publish(target.destination(), new Message(codec.toBody(payload), headers));
    }

    public void publish(List<String> destinations, Object payload) {
        destinations.forEach(d -> publish(d, payload));
    }
}

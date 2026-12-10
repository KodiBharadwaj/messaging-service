package com.messaging.service.core;

import com.messaging.service.model.Message;
import com.messaging.service.properties.BrokerProperties;
import com.messaging.service.properties.BrokerType;
import com.messaging.service.properties.DestinationProperties;

import java.util.function.Consumer;

public interface BrokerAdapter {
    BrokerType type();

    ListenerHandle createListener(BrokerProperties broker, DestinationProperties destination, Consumer<Message> handler);

    BrokerPublisher publisher(BrokerProperties broker);

    void close();
}

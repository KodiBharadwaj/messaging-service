package com.messaging.service.core;

import com.messaging.service.model.Message;

public interface BrokerPublisher {

    void publish(String destination, Message message);
}

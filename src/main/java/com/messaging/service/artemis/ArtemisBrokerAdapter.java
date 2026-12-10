package com.messaging.service.artemis;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Enumeration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

import com.messaging.service.core.BrokerAdapter;
import com.messaging.service.core.BrokerPublisher;
import com.messaging.service.core.ListenerHandle;
import com.messaging.service.model.Message;
import com.messaging.service.properties.BrokerProperties;
import com.messaging.service.properties.BrokerType;
import com.messaging.service.properties.DestinationProperties;

import jakarta.jms.BytesMessage;
import jakarta.jms.ConnectionFactory;
import jakarta.jms.JMSException;
import jakarta.jms.TextMessage;
import org.apache.activemq.artemis.jms.client.ActiveMQConnectionFactory;

import org.springframework.jms.connection.CachingConnectionFactory;
import org.springframework.jms.core.JmsTemplate;
import org.springframework.jms.listener.DefaultMessageListenerContainer;

/** Artemis implementation on top of Spring JMS. */
public class ArtemisBrokerAdapter implements BrokerAdapter {

    private final Map<String, ConnectionFactory> listenerFactories = new ConcurrentHashMap<>();
    private final Map<String, CachingConnectionFactory> publisherFactories = new ConcurrentHashMap<>();
    private final Map<String, BrokerPublisher> publishers = new ConcurrentHashMap<>();

    @Override
    public BrokerType type() {
        return BrokerType.ARTEMIS;
    }

    private ActiveMQConnectionFactory newFactory(BrokerProperties broker) {
        String url = "tcp://" + broker.getHost() + ":" + broker.portOrDefault();
        if (broker.getUsername() != null && !broker.getUsername().isBlank()) {
            return new ActiveMQConnectionFactory(url, broker.getUsername(), broker.getPassword());
        }
        return new ActiveMQConnectionFactory(url);
    }

    @Override
    public ListenerHandle createListener(BrokerProperties broker, DestinationProperties destination,
                                         Consumer<Message> handler) {
        ConnectionFactory factory = listenerFactories.computeIfAbsent(broker.getName(), k -> newFactory(broker));
        DefaultMessageListenerContainer container = new DefaultMessageListenerContainer();
        container.setConnectionFactory(factory);
        container.setDestinationName(destination.getName());
        container.setPubSubDomain(false);
        container.setConcurrency(destination.getConcurrency() == null ? "1" : destination.getConcurrency());
        container.setSessionTransacted(true); // exception in handler => rollback => redelivery
        container.setBeanName("artemis-" + broker.getName() + "-" + destination.getName());
        container.setMessageListener((jakarta.jms.MessageListener) jms -> {
            try {
                handler.accept(fromJms(jms));
            }
            catch (JMSException ex) {
                throw new IllegalStateException("Cannot read JMS message", ex);
            }
        });
        container.afterPropertiesSet();

        return new ListenerHandle() {
            @Override
            public void start() {
                container.start();
            }

            @Override
            public void stop() {
                container.stop();
            }

            @Override
            public boolean isRunning() {
                return container.isRunning();
            }

            @Override
            public void close() {
                container.shutdown();
            }
        };
    }

    @Override
    public BrokerPublisher publisher(BrokerProperties broker) {
        return publishers.computeIfAbsent(broker.getName(), k -> {
            CachingConnectionFactory caching = new CachingConnectionFactory(newFactory(broker));
            publisherFactories.put(k, caching);
            JmsTemplate template = new JmsTemplate(caching);
            template.setPubSubDomain(false);
            return (destination, message) -> template.send(destination, session -> {
                TextMessage jms = session.createTextMessage(message.getPayload());
                for (Map.Entry<String, Object> header : message.getHeaders().entrySet()) {
                    jms.setObjectProperty(sanitize(header.getKey()), simple(header.getValue()));
                }
                return jms;
            });
        });
    }

    @Override
    public void close() {
        publisherFactories.values().forEach(CachingConnectionFactory::destroy);
    }

    private static Message fromJms(jakarta.jms.Message jms) throws JMSException {
        String body;
        if (jms instanceof TextMessage text) {
            body = text.getText();
        }
        else if (jms instanceof BytesMessage bytes) {
            byte[] data = new byte[(int) bytes.getBodyLength()];
            bytes.readBytes(data);
            body = new String(data, StandardCharsets.UTF_8);
        }
        else {
            body = jms.toString();
        }
        Map<String, Object> headers = new LinkedHashMap<>();
        Enumeration<?> names = jms.getPropertyNames();
        for (Object name : Collections.list(names)) {
            headers.put(name.toString(), jms.getObjectProperty(name.toString()));
        }
        putIfPresent(headers, "JMSMessageID", jms.getJMSMessageID());
        putIfPresent(headers, "JMSCorrelationID", jms.getJMSCorrelationID());
        putIfPresent(headers, "JMSType", jms.getJMSType());
        return new Message(body, headers);
    }

    private static void putIfPresent(Map<String, Object> headers, String key, Object value) {
        if (value != null) {
            headers.put(key, value);
        }
    }

    /** JMS property names must be valid Java identifiers. */
    private static String sanitize(String name) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < name.length(); i++) {
            char c = name.charAt(i);
            sb.append(i == 0 ? (Character.isJavaIdentifierStart(c) ? c : '_')
                    : (Character.isJavaIdentifierPart(c) ? c : '_'));
        }
        return sb.toString();
    }

    /** JMS properties only allow primitives, wrappers and String. */
    private static Object simple(Object value) {
        if (value == null || value instanceof String || value instanceof Number || value instanceof Boolean) {
            return value;
        }
        return value.toString();
    }
}

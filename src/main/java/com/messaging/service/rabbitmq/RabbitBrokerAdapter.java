package com.messaging.service.rabbitmq;
import java.nio.charset.StandardCharsets;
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

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;

import org.springframework.amqp.AmqpException;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.FanoutExchange;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.listener.SimpleMessageListenerContainer;

/** RabbitMQ implementation on top of Spring AMQP. */
public class RabbitBrokerAdapter implements BrokerAdapter {

    private static final Log log = LogFactory.getLog(RabbitBrokerAdapter.class);

    private final Map<String, CachingConnectionFactory> factories = new ConcurrentHashMap<>();
    private final Map<String, BrokerPublisher> publishers = new ConcurrentHashMap<>();

    @Override
    public BrokerType type() {
        return BrokerType.RABBITMQ;
    }

    private CachingConnectionFactory factory(BrokerProperties broker) {
        return factories.computeIfAbsent(broker.getName(), k -> {
            CachingConnectionFactory cf = new CachingConnectionFactory(broker.getHost(), broker.portOrDefault());
            if (broker.getUsername() != null && !broker.getUsername().isBlank()) {
                cf.setUsername(broker.getUsername());
                cf.setPassword(broker.getPassword());
            }
            if (broker.getVirtualHost() != null) {
                cf.setVirtualHost(broker.getVirtualHost());
            }
            if (broker.isSsl() || broker.portOrDefault() == 5671) {
                try {
                    // TLS using JVM default trust store, with hostname verification
                    javax.net.ssl.SSLContext ctx = javax.net.ssl.SSLContext.getInstance("TLSv1.2");
                    ctx.init(null, null, null);
                    cf.getRabbitConnectionFactory().useSslProtocol(ctx);
                    cf.getRabbitConnectionFactory().enableHostnameVerification();
                }
                catch (java.security.GeneralSecurityException ex) {
                    throw new IllegalStateException("Could not initialise TLS for broker " + broker.getName(), ex);
                }
            }
            return cf;
        });
    }

    @Override
    public ListenerHandle createListener(BrokerProperties broker, DestinationProperties destination,
                                         Consumer<Message> handler) {
        CachingConnectionFactory cf = factory(broker);
        if (destination.isAutoCreate()) {
            try {
                declareTopology(new RabbitAdmin(cf), destination);
            }
            catch (AmqpException ex) {
                log.warn("Could not declare queue '" + destination.getName() + "' now (" + ex.getMessage()
                        + "); the listener will keep retrying to connect");
            }
        }
        SimpleMessageListenerContainer container = new SimpleMessageListenerContainer(cf);
        container.setQueueNames(destination.getName());
        container.setConcurrentConsumers(parseConcurrency(destination.getConcurrency()));
        if (destination.getPrefetch() != null) {
            container.setPrefetchCount(destination.getPrefetch());
        }
        container.setMissingQueuesFatal(false);
        // failed messages are rejected (dead-lettered if a DLX is configured) instead of looping forever
        container.setDefaultRequeueRejected(false);
        container.setAutoStartup(false);
        container.setBeanName("rabbit-" + broker.getName() + "-" + destination.getName());
        container.setMessageListener((org.springframework.amqp.core.MessageListener) m -> handler.accept(fromAmqp(m)));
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
                container.destroy();
            }
        };
    }

    /** Declares the queue and, when an exchange is configured, the exchange plus the queue binding. */
    private static void declareTopology(RabbitAdmin admin, DestinationProperties d) {
        Queue queue = new Queue(d.getName(), true);
        admin.declareQueue(queue);
        String exchangeName = d.getExchange();
        if (exchangeName == null || exchangeName.isBlank()) {
            return; // default exchange: routing key == queue name, no binding needed
        }
        String routingKey = d.getRoutingKey() == null || d.getRoutingKey().isBlank() ? d.getName()
                : d.getRoutingKey();
        String type = d.getExchangeType() == null ? "topic" : d.getExchangeType().toLowerCase();
        switch (type) {
            case "direct" -> {
                DirectExchange ex = new DirectExchange(exchangeName);
                admin.declareExchange(ex);
                admin.declareBinding(BindingBuilder.bind(queue).to(ex).with(routingKey));
            }
            case "fanout" -> {
                FanoutExchange ex = new FanoutExchange(exchangeName);
                admin.declareExchange(ex);
                admin.declareBinding(BindingBuilder.bind(queue).to(ex));
            }
            case "topic" -> {
                TopicExchange ex = new TopicExchange(exchangeName);
                admin.declareExchange(ex);
                admin.declareBinding(BindingBuilder.bind(queue).to(ex).with(routingKey));
            }
            default -> throw new IllegalStateException("Unsupported exchange type: " + type);
        }
    }

    @Override
    public BrokerPublisher publisher(BrokerProperties broker) {
        return publishers.computeIfAbsent(broker.getName(), k -> {
            RabbitTemplate template = new RabbitTemplate(factory(broker));
            return (destination, message) -> {
                DestinationProperties props = broker.destinationOrDefault(destination);
                String exchange = props.getExchange() == null ? "" : props.getExchange();
                String routingKey = props.getRoutingKey() == null || props.getRoutingKey().isBlank() ? destination
                        : props.getRoutingKey();
                MessageProperties mp = new MessageProperties();
                mp.setContentType(MessageProperties.CONTENT_TYPE_JSON);
                mp.setContentEncoding(StandardCharsets.UTF_8.name());
                mp.setDeliveryMode(MessageDeliveryMode.PERSISTENT);
                message.getHeaders().forEach((name, value) -> mp.setHeader(name, simple(value)));
                template.send(exchange, routingKey, new org.springframework.amqp.core.Message(
                        message.getPayload().getBytes(StandardCharsets.UTF_8), mp));
            };
        });
    }

    @Override
    public void close() {
        factories.values().forEach(CachingConnectionFactory::destroy);
    }

    private static Message fromAmqp(org.springframework.amqp.core.Message amqp) {
        MessageProperties mp = amqp.getMessageProperties();
        Map<String, Object> headers = new LinkedHashMap<>(mp.getHeaders());
        putIfPresent(headers, "messageId", mp.getMessageId());
        putIfPresent(headers, "correlationId", mp.getCorrelationId());
        putIfPresent(headers, "contentType", mp.getContentType());
        putIfPresent(headers, "type", mp.getType());
        return new Message(new String(amqp.getBody(), StandardCharsets.UTF_8), headers);
    }

    private static void putIfPresent(Map<String, Object> headers, String key, Object value) {
        if (value != null) {
            headers.put(key, value);
        }
    }

    /** Accepts "3" or an Artemis-style range "1-3" (uses the upper bound). */
    private static int parseConcurrency(String value) {
        if (value == null || value.isBlank()) {
            return 1;
        }
        String v = value.trim();
        int dash = v.indexOf('-');
        return Integer.parseInt(dash > 0 ? v.substring(dash + 1) : v);
    }

    private static Object simple(Object value) {
        if (value == null || value instanceof String || value instanceof Number || value instanceof Boolean) {
            return value;
        }
        return value.toString();
    }
}










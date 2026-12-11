package com.messaging.service.autoconfigure;

import java.util.List;

import com.messaging.service.api.ListenerControlService;
import com.messaging.service.api.MessagePublisher;
import com.messaging.service.artemis.ArtemisBrokerAdapter;
import com.messaging.service.core.BrokerAdapter;
import com.messaging.service.core.BrokerRegistry;
import com.messaging.service.core.MessageCodec;
import com.messaging.service.core.MessageListenerManager;
import com.messaging.service.rabbitmq.RabbitBrokerAdapter;

import com.messaging.service.sqs.SqsBrokerAdapter;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Activated when {@code messaging.broker} is set. The broker (artemis / rabbitmq) is chosen per entry via
 * its {@code type}; nothing else changes in the consuming application.
 */
@AutoConfiguration
@ConditionalOnProperty(prefix = "messaging", name = "broker")
public class MessagingAutoConfiguration {

    static {
        System.out.println("========== MESSAGING AUTO CONFIGURATION LOADED ==========");
    }

    @Bean
    @ConditionalOnMissingBean
    MessageCodec messageCodec() {
        return new MessageCodec();
    }

    @Bean
    @ConditionalOnMissingBean
    BrokerRegistry brokerRegistry(@Value("${messaging.broker}") String brokerJson, MessageCodec codec) {
        return new BrokerRegistry(brokerJson, codec);
    }

    @Bean
    @ConditionalOnMissingBean
    MessagePublisher messagePublisher(BrokerRegistry registry, List<BrokerAdapter> adapters, MessageCodec codec) {
        return new MessagePublisher(registry, adapters, codec);
    }

    @Bean
    @ConditionalOnMissingBean
    static MessageListenerManager messageListenerManager(MessageCodec codec) {
        return new MessageListenerManager(codec);
    }

    @Bean
    @ConditionalOnMissingBean
    ListenerControlService listenerControlService(MessageListenerManager manager) {
        return new ListenerControlService(manager);
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = "org.apache.activemq.artemis.jms.client.ActiveMQConnectionFactory")
    static class ArtemisConfiguration {

        @Bean(destroyMethod = "close")
        ArtemisBrokerAdapter artemisBrokerAdapter() {
            return new ArtemisBrokerAdapter();
        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = "org.springframework.amqp.rabbit.core.RabbitTemplate")
    static class RabbitConfiguration {

        @Bean(destroyMethod = "close")
        RabbitBrokerAdapter rabbitBrokerAdapter() {
            return new RabbitBrokerAdapter();
        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = "software.amazon.awssdk.services.sqs.SqsClient")
    static class SqsConfiguration {
        @Bean(destroyMethod = "close")
        SqsBrokerAdapter sqsBrokerAdapter() {
            return new SqsBrokerAdapter();
        }
    }
}
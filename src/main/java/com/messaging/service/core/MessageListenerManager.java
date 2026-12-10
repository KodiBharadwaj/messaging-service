package com.messaging.service.core;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.messaging.service.annotation.MessageListener;
import com.messaging.service.properties.BrokerType;

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;

import org.springframework.aop.support.AopUtils;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ApplicationContextAware;
import org.springframework.context.EnvironmentAware;
import org.springframework.core.MethodIntrospector;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.core.env.Environment;

/**
 * Finds {@link MessageListener} methods, and once the context is ready creates one container per
 * destination on the broker the registry assigns it to, then starts them.
 */
public class MessageListenerManager
        implements BeanPostProcessor, SmartInitializingSingleton, DisposableBean, EnvironmentAware,
        ApplicationContextAware {

    private static final Log log = LogFactory.getLog(MessageListenerManager.class);

    private record Endpoint(Object bean, Method method, String[] destinations) {
    }

    private final MessageCodec codec;
    private final List<Endpoint> endpoints = new ArrayList<>();
    private final Map<String, List<ListenerHandle>> handlesByDestination = new LinkedHashMap<>();
    private Environment environment;
    private ApplicationContext context;

    public MessageListenerManager(MessageCodec codec) {
        this.codec = codec;
    }

    @Override
    public void setEnvironment(Environment environment) {
        this.environment = environment;
    }

    @Override
    public void setApplicationContext(ApplicationContext applicationContext) throws BeansException {
        this.context = applicationContext;
    }

    @Override
    public Object postProcessAfterInitialization(Object bean, String beanName) throws BeansException {
        Class<?> targetClass = AopUtils.getTargetClass(bean);
        Map<Method, MessageListener> annotated = MethodIntrospector.selectMethods(targetClass,
                (MethodIntrospector.MetadataLookup<MessageListener>) m -> AnnotatedElementUtils
                        .findMergedAnnotation(m, MessageListener.class));
        annotated.forEach((method, annotation) -> {
            Method invocable = AopUtils.selectInvocableMethod(method, bean.getClass());
            endpoints.add(new Endpoint(bean, invocable, annotation.destination()));
        });
        return bean;
    }

    @Override
    public void afterSingletonsInstantiated() {
        if (endpoints.isEmpty()) {
            return;
        }
        BrokerRegistry registry = context.getBeanProvider(BrokerRegistry.class).getIfAvailable();
        if (registry == null) {
            throw new IllegalStateException("@MessageListener found but messaging.broker is not configured");
        }
        Map<BrokerType, BrokerAdapter> adapters = new EnumMap<>(BrokerType.class);
        context.getBeansOfType(BrokerAdapter.class).values().forEach(a -> adapters.put(a.type(), a));

        List<ListenerHandle> all = new ArrayList<>();
        for (Endpoint endpoint : endpoints) {
            ListenerInvoker invoker = new ListenerInvoker(endpoint.bean(), endpoint.method(), codec);
            for (String raw : endpoint.destinations()) {
                String reference = environment.resolveRequiredPlaceholders(raw);
                BrokerRegistry.Target target = registry.resolve(reference);
                BrokerAdapter adapter = adapters.get(target.broker().brokerType());
                if (adapter == null) {
                    throw new IllegalStateException("Broker '" + target.broker().getName() + "' is type "
                            + target.broker().brokerType() + " but its client library is not on the classpath");
                }
                ListenerHandle handle = adapter.createListener(target.broker(),
                        target.broker().destinationOrDefault(target.destination()), invoker::invoke);
                handlesByDestination.computeIfAbsent(target.destination(), k -> new ArrayList<>()).add(handle);
                all.add(handle);
                log.info("Listener " + endpoint.method().getName() + " bound to '" + target.destination() + "' on "
                        + target.broker());
            }
        }
        all.forEach(ListenerHandle::start);
    }

    public void pause(String destination) {
        handles(destination).forEach(ListenerHandle::stop);
    }

    public void resume(String destination) {
        handles(destination).forEach(ListenerHandle::start);
    }

    public boolean isRunning(String destination) {
        return handles(destination).stream().allMatch(ListenerHandle::isRunning);
    }

    private List<ListenerHandle> handles(String destination) {
        String resolved = environment.resolvePlaceholders(destination);
        List<ListenerHandle> handles = handlesByDestination.get(resolved);
        if (handles == null) {
            throw new IllegalArgumentException("No listener registered for destination '" + resolved + "'");
        }
        return handles;
    }

    @Override
    public void destroy() {
        handlesByDestination.values().forEach(list -> list.forEach(h -> {
            try {
                h.close();
            }
            catch (RuntimeException ex) {
                log.warn("Failed to close listener", ex);
            }
        }));
    }
}


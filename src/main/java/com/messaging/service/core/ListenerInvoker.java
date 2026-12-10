package com.messaging.service.core;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Parameter;
import java.util.Map;

import com.messaging.service.annotation.MessageHeaders;
import com.messaging.service.model.Message;

import org.springframework.util.ReflectionUtils;

/** Invokes an {@code @MessageListener} method, resolving its parameters from a {@link Message}. */
public class ListenerInvoker {

    private final Object bean;
    private final Method method;
    private final MessageCodec codec;

    public ListenerInvoker(Object bean, Method method, MessageCodec codec) {
        this.bean = bean;
        this.method = method;
        this.codec = codec;
        ReflectionUtils.makeAccessible(method);
    }

    public void invoke(Message message) {
        Parameter[] parameters = method.getParameters();
        Object[] args = new Object[parameters.length];
        for (int i = 0; i < parameters.length; i++) {
            Parameter p = parameters[i];
            if (p.isAnnotationPresent(MessageHeaders.class) && Map.class.isAssignableFrom(p.getType())) {
                args[i] = message.getHeaders();
            }
            else if (Message.class.isAssignableFrom(p.getType())) {
                args[i] = message;
            }
            else {
                args[i] = codec.fromBody(message.getPayload(), p.getParameterizedType());
            }
        }
        try {
            method.invoke(bean, args);
        }
        catch (InvocationTargetException ex) {
            Throwable cause = ex.getTargetException();
            if (cause instanceof RuntimeException re) {
                throw re;
            }
            if (cause instanceof Error err) {
                throw err;
            }
            throw new IllegalStateException(cause);
        }
        catch (IllegalAccessException ex) {
            throw new IllegalStateException(ex);
        }
    }
}
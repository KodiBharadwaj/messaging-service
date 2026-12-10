package com.messaging.service.core;

import java.lang.reflect.Type;
import java.nio.charset.StandardCharsets;

import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

/** Converts between Java objects and the text payload. */
public class MessageCodec {

    private final JsonMapper mapper = JsonMapper.builder()
            .findAndAddModules()
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .build();

    public String toBody(Object payload) {
        if (payload instanceof String s) {
            return s;
        }
        if (payload instanceof byte[] bytes) {
            return new String(bytes, StandardCharsets.UTF_8);
        }
        return mapper.writeValueAsString(payload);
    }

    public Object fromBody(String body, Type targetType) {
        if (targetType == String.class || targetType == Object.class) {
            return body;
        }
        if (targetType == byte[].class) {
            return body == null ? null : body.getBytes(StandardCharsets.UTF_8);
        }
        return mapper.readValue(body, mapper.constructType(targetType));
    }

    public <T> T parse(String json, Class<T> type) {
        return mapper.readValue(json, type);
    }
}
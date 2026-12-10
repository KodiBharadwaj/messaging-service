package com.messaging.service.model;

import java.util.LinkedHashMap;
import java.util.Map;

public class Message {
    public String payload;
    private Map<String, Object> headers = new LinkedHashMap<>();

    public Message() {}

    public Message(String payload, Map<String, Object> headers) {
        this.payload = payload;
        if(headers != null) {
            this.headers.putAll(headers);
        }
    }

    public String getPayload() {
        return payload;
    }

    public void setPayload(String payload) {
        this.payload = payload;
    }

    public Map<String, Object> getHeaders() {
        return headers;
    }

    public void setHeaders(Map<String, Object> headers) {
        this.headers = headers;
    }

    public void addHeader(String name, Object value) {
        this.headers.put(name, value);
    }

    @Override
    public String toString() {
        return "Message{payload=" + payload + ", headers=" + headers + '}';
    }
}

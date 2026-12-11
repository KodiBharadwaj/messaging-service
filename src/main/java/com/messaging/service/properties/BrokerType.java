package com.messaging.service.properties;

public enum BrokerType {
    ARTEMIS, RABBITMQ, SQS;

    public static BrokerType fromValue(String value) {
        if (value != null) {
            String normalized = value.trim().replace("-", "").replace("_", "");
            for (BrokerType type : values()) {
                if (type.name().equalsIgnoreCase(normalized)) {
                    return type;
                }
            }
            if ("rabbit".equalsIgnoreCase(normalized)) {
                return RABBITMQ;
            }
        }
        throw new IllegalArgumentException("Unsupported broker type '" + value + "'. Supported: artemis, rabbitmq, Aws Sqs");
    }
}

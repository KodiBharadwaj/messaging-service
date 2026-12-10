package com.messaging.service.core;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.messaging.service.properties.BrokerProperties;
import com.messaging.service.properties.DestinationProperties;

/**
 * Parses the {@code messaging.broker} JSON array and answers "which broker serves this destination".
 * A destination can be referenced as {@code queue} or {@code brokerName:queue}.
 */
public class BrokerRegistry {

    public record Target(BrokerProperties broker, String destination) {
    }

    private final List<BrokerProperties> brokers;
    private final Map<String, BrokerProperties> byName = new LinkedHashMap<>();
    private final Map<String, BrokerProperties> byDestination = new LinkedHashMap<>();

    public BrokerRegistry(String json, MessageCodec codec) {
        if (json == null || json.isBlank()) {
            throw new IllegalStateException("messaging.broker is empty");
        }
        BrokerProperties[] parsed;
        try {
            parsed = codec.parse(json, BrokerProperties[].class);
        }
        catch (RuntimeException ex) {
            throw new IllegalStateException("messaging.broker is not a valid JSON array of brokers: " + ex.getMessage(),
                    ex);
        }
        this.brokers = List.of(parsed);
        for (BrokerProperties broker : brokers) {
            validate(broker);
            broker.brokerType(); // fails fast on unknown type
            byName.put(broker.getName(), broker);
            for (DestinationProperties d : broker.getDestination()) {
                BrokerProperties previous = byDestination.putIfAbsent(d.getName(), broker);
                if (previous != null && previous != broker) {
                    throw new IllegalStateException("Destination '" + d.getName() + "' is configured on both brokers '"
                            + previous.getName() + "' and '" + broker.getName() + "'");
                }
            }
        }
    }

    private void validate(BrokerProperties broker) {
        if (broker.getName() == null || broker.getName().isBlank()) {
            throw new IllegalStateException("Every broker needs a 'name'");
        }
        if (byName.containsKey(broker.getName())) {
            throw new IllegalStateException("Duplicate broker name '" + broker.getName() + "'");
        }
        for (DestinationProperties d : broker.getDestination()) {
            if (d.getName() == null || d.getName().isBlank()) {
                throw new IllegalStateException("Broker '" + broker.getName() + "' has a destination without a 'name'");
            }
        }
    }

    public List<BrokerProperties> brokers() {
        return new ArrayList<>(brokers);
    }

    public Target resolve(String reference) {
        int idx = reference.indexOf(':');
        if (idx > 0) {
            BrokerProperties qualified = byName.get(reference.substring(0, idx));
            if (qualified != null) {
                return new Target(qualified, reference.substring(idx + 1));
            }
        }
        BrokerProperties broker = byDestination.get(reference);
        if (broker == null && brokers.size() == 1) {
            broker = brokers.get(0); // publish-only destination on the sole broker
        }
        if (broker == null) {
            throw new IllegalArgumentException("Destination '" + reference
                    + "' is not configured on any broker. Add it to messaging.broker or use 'brokerName:destination'.");
        }
        return new Target(broker, reference);
    }
}
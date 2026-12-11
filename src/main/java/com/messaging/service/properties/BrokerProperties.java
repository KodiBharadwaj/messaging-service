package com.messaging.service.properties;

import java.util.ArrayList;
import java.util.List;

public class BrokerProperties {

    private String name;
    private String type;
    private String host = "localhost";
    private String port;
    private String username;
    private String password;
    /** RabbitMq only */
    private String virtualHost = "/";
    /** Rabbit mq only: use Tls(needed for port 5671. e.g: cloudAMQP) */
    private boolean ssl;

    /** SQS only */
    private String accessKey;
    private String secretKey;
    private String region;
    /** endpoint override (e.g: localstack) */
    private String endPoint;
    private List<DestinationProperties> destination = new ArrayList<>();

    public String getAccessKey() {
        return accessKey;
    }

    public void setAccessKey(String accessKey) {
        this.accessKey = accessKey;
    }

    public String getSecretKey() {
        return secretKey;
    }

    public void setSecretKey(String secretKey) {
        this.secretKey = secretKey;
    }

    public String getRegion() {
        return region;
    }

    public void setRegion(String region) {
        this.region = region;
    }

    public String getEndPoint() {
        return endPoint;
    }

    public void setEndPoint(String endPoint) {
        this.endPoint = endPoint;
    }

    public BrokerType brokerType() {
        return BrokerType.fromValue(type);
    }

    public int portOrDefault() {
        if(port != null && !port.isBlank()) {
            return Integer.parseInt(port.trim());
        }
        return brokerType() == BrokerType.RABBITMQ ? 5672 : 61616;
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public String getType() {
        return type;
    }

    public void setType(String type) {
        this.type = type;
    }

    public String getHost() {
        return host;
    }

    public void setHost(String host) {
        this.host = host;
    }

    public String getPort() {
        return port;
    }

    public void setPort(String port) {
        this.port = port;
    }

    public String getUsername() {
        return username;
    }

    public void setUsername(String username) {
        this.username = username;
    }

    public String getPassword() {
        return password;
    }

    public void setPassword(String password) {
        this.password = password;
    }

    public String getVirtualHost() {
        return virtualHost;
    }

    public void setVirtualHost(String virtualHost) {
        this.virtualHost = virtualHost;
    }

    public List<DestinationProperties> getDestination() {
        return destination;
    }

    public void setDestination(List<DestinationProperties> destination) {
        this.destination = destination;
    }

    public boolean isSsl() {
        return ssl;
    }

    public void setSsl(boolean ssl) {
        this.ssl = ssl;
    }

    public DestinationProperties destinationOrDefault(final String destinationName) {
        return destination.stream().filter(d -> destinationName.equals(d.getName())).findFirst().orElseGet(() -> {
            DestinationProperties d = new DestinationProperties();
            d.setName(destinationName);
            return d;
        });
    }

    @Override
    public String toString() {
        return "BrokerProperties{name=" + name + ", type=" + type + ", host=" + host + ", port" + port + '}';
    }
}

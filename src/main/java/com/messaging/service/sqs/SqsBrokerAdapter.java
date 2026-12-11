package com.messaging.service.sqs;

import java.net.URI;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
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

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.CreateQueueRequest;
import software.amazon.awssdk.services.sqs.model.DeleteMessageRequest;
import software.amazon.awssdk.services.sqs.model.MessageAttributeValue;
import software.amazon.awssdk.services.sqs.model.QueueDoesNotExistException;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;

public class SqsBrokerAdapter implements BrokerAdapter {

    private static final Log log = LogFactory.getLog(SqsBrokerAdapter.class);

    private final Map<String, SqsClient> clients = new ConcurrentHashMap<>();
    private final Map<String, String> queueUrls = new ConcurrentHashMap<>();
    private final Map<String, BrokerPublisher> publishers = new ConcurrentHashMap<>();

    @Override
    public BrokerType type() {
        return BrokerType.SQS;
    }

    private SqsClient client(BrokerProperties broker) {
        return clients.computeIfAbsent(broker.getName(), k -> {
            var builder = SqsClient.builder();
            if (broker.getRegion() == null || broker.getRegion().isBlank()) {
                throw new IllegalStateException("Broker '" + broker.getName() + "' (sqs) needs a 'region'");
            }
            builder.region(Region.of(broker.getRegion().trim()));
            builder.credentialsProvider(credentials(broker));
            if (broker.getEndPoint() != null && !broker.getEndPoint().isBlank()) {
                builder.endpointOverride(URI.create(broker.getEndPoint().trim()));
            }
            return builder.build();
        });
    }

    private static AwsCredentialsProvider credentials(BrokerProperties broker) {
        boolean hasAccess = broker.getAccessKey() != null && !broker.getAccessKey().isBlank();
        boolean hasSecret = broker.getSecretKey() != null && !broker.getSecretKey().isBlank();
        if (hasAccess != hasSecret) {
            throw new IllegalStateException(
                    "Broker '" + broker.getName() + "' (sqs) needs both 'accessKey' and 'secretKey', or neither");
        }
        if (hasAccess) {
            return StaticCredentialsProvider
                    .create(AwsBasicCredentials.create(broker.getAccessKey().trim(), broker.getSecretKey().trim()));
        }
        return DefaultCredentialsProvider.builder().build();
    }

    private String queueUrl(BrokerProperties broker, String queueName, boolean autoCreate) {
        return queueUrls.computeIfAbsent(broker.getName() + "/" + queueName, k -> {
            SqsClient sqs = client(broker);
            if (autoCreate) {
                return sqs.createQueue(CreateQueueRequest.builder().queueName(queueName).build()).queueUrl();
            }
            try {
                return sqs.getQueueUrl(b -> b.queueName(queueName)).queueUrl();
            }
            catch (QueueDoesNotExistException ex) {
                throw new IllegalStateException("SQS queue '" + queueName + "' does not exist", ex);
            }
        });
    }

    @Override
    public ListenerHandle createListener(BrokerProperties broker, DestinationProperties destination,
                                         Consumer<Message> handler) {
        SqsClient sqs = client(broker);
        int threads = parseConcurrency(destination.getConcurrency());
        int batch = destination.getPrefetch() == null ? 10 : Math.max(1, Math.min(10, destination.getPrefetch()));
        String name = "sqs-" + broker.getName() + "-" + destination.getName();

        return new ListenerHandle() {
            private final AtomicBoolean running = new AtomicBoolean();
            private ExecutorService pool;

            @Override
            public synchronized void start() {
                if (!running.compareAndSet(false, true)) {
                    return;
                }
                pool = Executors.newFixedThreadPool(threads, r -> {
                    Thread t = new Thread(r, name);
                    t.setDaemon(true);
                    return t;
                });
                for (int i = 0; i < threads; i++) {
                    pool.submit(() -> poll());
                }
            }

            private void poll() {
                String url = null;
                while (running.get()) {
                    try {
                        if (url == null) {
                            url = queueUrl(broker, destination.getName(), destination.isAutoCreate());
                        }
                        var response = sqs.receiveMessage(ReceiveMessageRequest.builder().queueUrl(url)
                                .maxNumberOfMessages(batch).waitTimeSeconds(20)
                                .messageAttributeNames("All").messageSystemAttributeNamesWithStrings("All")
                                .build());
                        for (var m : response.messages()) {
                            try {
                                handler.accept(fromSqs(m));
                                sqs.deleteMessage(DeleteMessageRequest.builder().queueUrl(url)
                                        .receiptHandle(m.receiptHandle()).build());
                            }
                            catch (RuntimeException ex) {
                                log.warn("Handler failed for SQS message " + m.messageId()
                                        + "; it will be redelivered after the visibility timeout", ex);
                            }
                        }
                    }
                    catch (RuntimeException ex) {
                        if (!running.get()) {
                            return;
                        }
                        log.warn("SQS polling error on '" + destination.getName() + "' (" + ex.getMessage()
                                + "); retrying in 5s");
                        queueUrls.remove(broker.getName() + "/" + destination.getName());
                        url = null;
                        try {
                            Thread.sleep(5000);
                        }
                        catch (InterruptedException ie) {
                            Thread.currentThread().interrupt();
                            return;
                        }
                    }
                }
            }

            @Override
            public synchronized void stop() {
                if (!running.compareAndSet(true, false)) {
                    return;
                }
                pool.shutdownNow();
                try {
                    pool.awaitTermination(5, TimeUnit.SECONDS);
                }
                catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
            }

            @Override
            public boolean isRunning() {
                return running.get();
            }

            @Override
            public void close() {
                stop();
            }
        };
    }

    @Override
    public BrokerPublisher publisher(BrokerProperties broker) {
        return publishers.computeIfAbsent(broker.getName(), k -> (destination, message) -> {
            DestinationProperties props = broker.destinationOrDefault(destination);
            String url = queueUrl(broker, destination, props.isAutoCreate());
            Map<String, MessageAttributeValue> attrs = new LinkedHashMap<>();
            message.getHeaders().forEach((n, v) -> {
                if (v != null) {
                    attrs.put(n, MessageAttributeValue.builder().dataType("String").stringValue(v.toString())
                            .build());
                }
            });
            client(broker).sendMessage(SendMessageRequest.builder().queueUrl(url).messageBody(message.getPayload())
                    .messageAttributes(attrs).build());
        });
    }

    @Override
    public void close() {
        clients.values().forEach(SqsClient::close);
        clients.clear();
        queueUrls.clear();
    }

    private static Message fromSqs(software.amazon.awssdk.services.sqs.model.Message sqs) {
        Map<String, Object> headers = new LinkedHashMap<>();
        sqs.messageAttributes().forEach((n, v) -> headers.put(n, v.stringValue()));
        headers.put("messageId", sqs.messageId());
        return new Message(sqs.body(), headers);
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
}

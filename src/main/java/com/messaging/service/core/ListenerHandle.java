package com.messaging.service.core;

public interface ListenerHandle {

    void start();

    void stop();

    boolean isRunning();

    void close();
}

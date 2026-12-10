package com.messaging.service.api;

import com.messaging.service.core.MessageListenerManager;

public class ListenerControlService {

    private final MessageListenerManager manager;

    public ListenerControlService(MessageListenerManager manager) {
        this.manager = manager;
    }

    public void pauseListener(String destination) {
        manager.pause(destination);
    }

    public void resumeListener(String destination) {
        manager.resume(destination);
    }

    public boolean isRunning(String destination) {
        return manager.isRunning(destination);
    }
}

package com.wmscachecoherence.event;

public interface InvalidationPublisher {
    void publish(InvalidationEvent event);
}

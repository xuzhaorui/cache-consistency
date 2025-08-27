package com.wmscachecoherence.event;

public record InvalidationEvent(String key, long ver, long ts, String type) {}

package com.wmscachecoherence.domain;

public class CacheEntry<T> {
  public final T value;
  public final long version;
  public CacheEntry(T v, long ver) { this.value=v; this.version=ver; }
}

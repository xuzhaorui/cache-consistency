package com.wmscachecoherence.util;

import java.util.HashMap;
import java.util.Map;

public final class RequestContext {
  private static final ThreadLocal<Map<String, Long>> MIN_VERSIONS = ThreadLocal.withInitial(HashMap::new);
  public static long minVersion(String key) { return MIN_VERSIONS.get().getOrDefault(key, 0L); }
  public static void setMinVersion(String key, long v) { MIN_VERSIONS.get().put(key, v); }
  public static void clear() { MIN_VERSIONS.remove(); }
}

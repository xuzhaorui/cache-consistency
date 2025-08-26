package com.wmscachecoherence.service;

public final class CacheKeys {
  public static String stockKey(String itemId) { return "stock:"+itemId; }
  public static String stockVerKey(String itemId) { return "stock:"+itemId+":ver"; }
  public static String codeKey(String code) { return "uniqueCode:"+code; }
  public static String codeVerKey(String code) { return "uniqueCode:"+code+":ver"; }
}

package com.wmscachecoherence.service;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

@Setter
@Getter
@Component
@ConfigurationProperties(prefix = "app.fault")
public class FaultSwitches {
  private boolean consumerPaused = false;
  private long publishDelayMs = 0L;

}

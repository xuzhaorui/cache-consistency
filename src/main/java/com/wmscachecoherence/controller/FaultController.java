// src/main/java/com/example/inventory/controller/FaultController.java
package com.wmscachecoherence.controller;

import com.wmscachecoherence.service.FaultSwitches;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/act/fault")
public class FaultController {
  private final FaultSwitches fault;
  public FaultController(FaultSwitches fault) { this.fault = fault; }

  @PostMapping("/pause")
  public String pause() { fault.setConsumerPaused(true); return "consumerPaused=true"; }

  @PostMapping("/resume")
  public String resume() { fault.setConsumerPaused(false); return "consumerPaused=false"; }

  @PostMapping("/delay/{ms}")
  public String setDelay(@PathVariable long ms) { fault.setPublishDelayMs(ms); return "publishDelayMs="+ms; }

  @GetMapping("/status")
  public String status() {
    return "consumerPaused=" + fault.isConsumerPaused() + ", publishDelayMs=" + fault.getPublishDelayMs();
  }
}

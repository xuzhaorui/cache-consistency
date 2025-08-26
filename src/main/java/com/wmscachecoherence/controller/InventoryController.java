package com.wmscachecoherence.controller;


import com.wmscachecoherence.service.InventoryService;
import com.wmscachecoherence.service.UniqueCodeService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

@RestController
@RequestMapping("/api")
public class InventoryController {
  private final InventoryService inventory;
  private final UniqueCodeService codes;

  public InventoryController(InventoryService inventory, UniqueCodeService codes) {
    this.inventory = inventory; this.codes = codes;
  }

  // --- 库存余量 ---
  @GetMapping("/stock/{itemId}")
  public ResponseEntity<?> getStock(@PathVariable String itemId) {
    return inventory.getStock(itemId).<ResponseEntity<?>>map(ResponseEntity::ok).orElseGet(() -> ResponseEntity.notFound().build());
  }

  @PostMapping("/stock/{itemId}/in")
  public Object stockIn(@PathVariable String itemId, @RequestParam int qty) {
    return inventory.in(itemId, qty);
  }

  @PostMapping("/stock/{itemId}/out")
  public Object stockOut(@PathVariable String itemId, @RequestParam int qty) {
    return inventory.out(itemId, qty);
  }

  // --- 唯一码 ---
  @GetMapping("/code/{code}")
  public Object getCode(@PathVariable String code) {
    return codes.get(code).orElse(null);
  }

  @PostMapping("/code/{code}/occupy")
  public Object occupy(@PathVariable String code) {
    return codes.occupy(code);
  }

  @PostMapping("/code/{code}/release")
  public Object release(@PathVariable String code) {
    return codes.release(code);
  }
}

package com.wmscachecoherence.domain;

import jakarta.persistence.*;
import lombok.Data;

import java.time.Instant;

@Entity
@Table(name = "inventory_item")
@Data
public class InventoryItem {
  @Id @GeneratedValue(strategy = GenerationType.IDENTITY)
  private Long id;
  @Column(name = "item_id", unique = true, nullable = false)
  private String itemId;
  @Column(nullable = false)
  private int quantity;
  @Column(name = "updated_at")
  private Instant updatedAt;
  // getters/setters
  // ...
}

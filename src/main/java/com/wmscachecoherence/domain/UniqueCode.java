package com.wmscachecoherence.domain;

import jakarta.persistence.*;
import lombok.Data;

import java.time.Instant;

@Entity
@Table(name = "unique_code")
@Data
public class UniqueCode {
  @Id @GeneratedValue(strategy = GenerationType.IDENTITY)
  private Long id;
  @Column(unique = true, nullable = false)
  private String code;
  @Column(nullable = false)
  private String status; // valid / invalid
  @Column(name = "updated_at")
  private Instant updatedAt;


  // getters/setters
}

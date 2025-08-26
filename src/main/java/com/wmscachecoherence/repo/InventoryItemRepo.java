package com.wmscachecoherence.repo;

import com.wmscachecoherence.domain.InventoryItem;
import org.springframework.data.jpa.repository.JpaRepository;
import java.util.Optional;

public interface InventoryItemRepo extends JpaRepository<InventoryItem, Long> {
  Optional<InventoryItem> findByItemId(String itemId);
}

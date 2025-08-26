package com.wmscachecoherence.repo;

import com.wmscachecoherence.domain.UniqueCode;
import org.springframework.data.jpa.repository.JpaRepository;
import java.util.Optional;

public interface UniqueCodeRepo extends JpaRepository<UniqueCode, Long> {
  Optional<UniqueCode> findByCode(String code);
}

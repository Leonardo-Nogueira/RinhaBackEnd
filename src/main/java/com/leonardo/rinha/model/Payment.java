package com.leonardo.rinha.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.springframework.data.annotation.Id;
import org.springframework.data.domain.Persistable;
import org.springframework.data.relational.core.mapping.Column;
import org.springframework.data.relational.core.mapping.Table;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.UUID;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@Table("payments")
public class Payment implements Persistable<UUID> {

    @Id
    @Column("correlation_id")
    private UUID correlationId;

    private BigDecimal amount;

    private String status; // 'DEFAULT', 'FALLBACK', 'FAILED'

    @Column("requested_at")
    private LocalDateTime requestedAt;

    @Override
    public UUID getId() {
        return correlationId;
    }

    @Override
    public boolean isNew() {
        // Since we are generating UUIDs manually, we need to return true
        // to force an INSERT rather than an UPDATE when calling save().
        return true;
    }
}

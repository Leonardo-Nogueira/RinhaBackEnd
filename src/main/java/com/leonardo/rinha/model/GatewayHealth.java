package com.leonardo.rinha.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.springframework.data.annotation.Id;
import org.springframework.data.annotation.Transient;
import org.springframework.data.domain.Persistable;
import org.springframework.data.relational.core.mapping.Column;
import org.springframework.data.relational.core.mapping.Table;

import java.time.LocalDateTime;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@Table("gateway_health")
public class GatewayHealth implements Persistable<String> {
    @Id
    private String gateway; // 'default', 'fallback'
    
    @Column("is_healthy")
    private boolean isHealthy;
    
    private int delay;
    
    @Column("updated_at")
    private LocalDateTime updatedAt;

    @Transient
    @Builder.Default
    private boolean newEntity = false;

    @Override
    public String getId() {
        return gateway;
    }

    @Override
    public boolean isNew() {
        return newEntity;
    }
}

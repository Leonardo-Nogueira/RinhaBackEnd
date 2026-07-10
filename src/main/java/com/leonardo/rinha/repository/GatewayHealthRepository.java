package com.leonardo.rinha.repository;

import com.leonardo.rinha.model.GatewayHealth;
import org.springframework.data.r2dbc.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.data.repository.reactive.ReactiveCrudRepository;
import reactor.core.publisher.Mono;

import java.time.LocalDateTime;

public interface GatewayHealthRepository extends ReactiveCrudRepository<GatewayHealth, String> {

    @Query("UPDATE gateway_health SET is_healthy = :isHealthy, delay = :delay, updated_at = :updatedAt " +
           "WHERE gateway = :gateway")
    Mono<Long> updateHealth(@Param("gateway") String gateway,
                            @Param("isHealthy") boolean isHealthy,
                            @Param("delay") int delay,
                            @Param("updatedAt") LocalDateTime updatedAt);
    
    @Query("UPDATE gateway_health SET updated_at = :lockTime " +
           "WHERE gateway = :gateway AND updated_at < :oldThreshold")
    Mono<Long> tryAcquireLock(@Param("gateway") String gateway,
                              @Param("lockTime") LocalDateTime lockTime,
                              @Param("oldThreshold") LocalDateTime oldThreshold);
}

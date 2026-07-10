package com.leonardo.rinha.service;

import com.leonardo.rinha.model.GatewayHealth;
import com.leonardo.rinha.repository.GatewayHealthRepository;
import lombok.Data;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Slf4j
@Service
public class GatewayHealthManager {

    private final GatewayHealthRepository repository;
    private final WebClient defaultWebClient;
    private final WebClient fallbackWebClient;

    private final Map<String, CachedHealth> localCache = new ConcurrentHashMap<>();

    public GatewayHealthManager(
            GatewayHealthRepository repository,
            @Value("${processors.default.url}") String defaultUrl,
            @Value("${processors.fallback.url}") String fallbackUrl) {
        this.repository = repository;
        this.defaultWebClient = WebClient.builder().baseUrl(defaultUrl).build();
        this.fallbackWebClient = WebClient.builder().baseUrl(fallbackUrl).build();
    }

    private static class CachedHealth {
        final GatewayHealth health;
        final long cachedAt;

        CachedHealth(GatewayHealth health, long cachedAt) {
            this.health = health;
            this.cachedAt = cachedAt;
        }
    }

    public Mono<GatewayHealth> getHealth(String gateway) {
        CachedHealth cached = localCache.get(gateway);
        long nowMs = System.currentTimeMillis();
        if (cached != null && (nowMs - cached.cachedAt) < 1000) {
            return Mono.just(cached.health);
        }

        return repository.findById(gateway)
                .switchIfEmpty(Mono.defer(() -> {
                    GatewayHealth initial = GatewayHealth.builder()
                            .gateway(gateway)
                            .isHealthy(true)
                            .delay(0)
                            .updatedAt(LocalDateTime.now().minusSeconds(10)) // Force immediate refresh
                            .newEntity(true)
                            .build();
                    return repository.save(initial)
                            .onErrorResume(error -> repository.findById(gateway));
                }))
                .flatMap(dbHealth -> {
                    LocalDateTime now = LocalDateTime.now();
                    if (dbHealth.getUpdatedAt().isBefore(now.minusSeconds(5))) {
                        // Health state is older than 5 seconds, attempt to acquire lock to refresh it
                        LocalDateTime oldThreshold = now.minusSeconds(5);
                        return repository.tryAcquireLock(gateway, now, oldThreshold)
                                .flatMap(rowsUpdated -> {
                                    if (rowsUpdated > 0) {
                                        // We won the lock, trigger the refresh asynchronously
                                        triggerRefresh(gateway, now)
                                                .subscribeOn(Schedulers.boundedElastic())
                                                .subscribe();
                                    }
                                    // Return the read DB health for now; the update will be reflected on next read
                                    localCache.put(gateway, new CachedHealth(dbHealth, nowMs));
                                    return Mono.just(dbHealth);
                                });
                    } else {
                        localCache.put(gateway, new CachedHealth(dbHealth, nowMs));
                        return Mono.just(dbHealth);
                    }
                });
    }

    private Mono<Void> triggerRefresh(String gateway, LocalDateTime refreshTime) {
        WebClient client = "default".equals(gateway) ? defaultWebClient : fallbackWebClient;
        return client.get()
                .uri("/payments/service-health")
                .retrieve()
                .bodyToMono(ServiceHealthResponse.class)
                .timeout(Duration.ofMillis(1500))
                .flatMap(response -> {
                    boolean isHealthy = !response.isFailure();
                    GatewayHealth health = GatewayHealth.builder()
                            .gateway(gateway)
                            .isHealthy(isHealthy)
                            .delay(response.getDelay())
                            .updatedAt(refreshTime)
                            .build();
                    localCache.put(gateway, new CachedHealth(health, System.currentTimeMillis()));
                    return repository.updateHealth(gateway, isHealthy, response.getDelay(), refreshTime)
                            .then();
                })
                .onErrorResume(error -> {
                    log.warn("Failed to check health for gateway {}: {}", gateway, error.getMessage());
                    GatewayHealth health = GatewayHealth.builder()
                            .gateway(gateway)
                            .isHealthy(false)
                            .delay(0)
                            .updatedAt(refreshTime)
                            .build();
                    localCache.put(gateway, new CachedHealth(health, System.currentTimeMillis()));
                    return repository.updateHealth(gateway, false, 0, refreshTime)
                            .then();
                });
    }

    public void markUnhealthy(String gateway) {
        LocalDateTime now = LocalDateTime.now();
        GatewayHealth health = GatewayHealth.builder()
                .gateway(gateway)
                .isHealthy(false)
                .delay(0)
                .updatedAt(now)
                .build();
        localCache.put(gateway, new CachedHealth(health, System.currentTimeMillis()));
        repository.updateHealth(gateway, false, 0, now).subscribe();
    }

    public Mono<Void> resetHealth() {
        localCache.clear();
        LocalDateTime now = LocalDateTime.now();
        return repository.updateHealth("default", true, 0, now)
                .then(repository.updateHealth("fallback", true, 0, now))
                .then();
    }

    @Data
    public static class ServiceHealthResponse {
        private int delay;
        private boolean failure;
    }
}

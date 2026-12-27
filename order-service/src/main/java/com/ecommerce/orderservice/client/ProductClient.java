package com.ecommerce.orderservice.client;

import io.github.resilience4j.bulkhead.annotation.Bulkhead;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.github.resilience4j.retry.annotation.Retry;
import io.github.resilience4j.timelimiter.annotation.TimeLimiter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.util.concurrent.CompletableFuture;

@Component
public class ProductClient {

    private static final Logger log = LoggerFactory.getLogger(ProductClient.class);

    private final RestClient restClient;

    public ProductClient(RestClient.Builder loadBalancedRestClientBuilder) {
        this.restClient = loadBalancedRestClientBuilder.baseUrl("http://product-service").build();
    }

    @CircuitBreaker(name = "productService", fallbackMethod = "fallbackGetProduct")
    @Retry(name = "productService")
    @TimeLimiter(name = "productService")
    @Bulkhead(name = "productService")
    public CompletableFuture<ProductDto> getProduct(Long productId) {
        return CompletableFuture.supplyAsync(() -> restClient.get()
                .uri("/api/products/{id}", productId)
                .retrieve()
                .body(ProductDto.class));
    }

    private CompletableFuture<ProductDto> fallbackGetProduct(Long productId, Throwable t) {
        log.warn("Repli déclenché pour le produit {} — cause : {}", productId, t.toString());
        return CompletableFuture.failedFuture(new ProductServiceUnavailableException(productId, t));
    }
}

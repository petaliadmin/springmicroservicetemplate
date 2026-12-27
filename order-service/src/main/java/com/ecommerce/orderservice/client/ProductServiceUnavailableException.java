package com.ecommerce.orderservice.client;

public class ProductServiceUnavailableException extends RuntimeException {

    public ProductServiceUnavailableException(Long productId, Throwable cause) {
        super("product-service indisponible pour le produit " + productId, cause);
    }
}

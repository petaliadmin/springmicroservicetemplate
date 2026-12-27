package com.ecommerce.orderservice.service;

import com.ecommerce.orderservice.client.ProductClient;
import com.ecommerce.orderservice.client.ProductDto;
import com.ecommerce.orderservice.client.ProductServiceUnavailableException;
import com.ecommerce.orderservice.dto.OrderRequest;
import com.ecommerce.orderservice.dto.OrderResponse;
import com.ecommerce.orderservice.entity.Order;
import com.ecommerce.orderservice.entity.OrderStatus;
import com.ecommerce.orderservice.event.OrderCreatedEvent;
import com.ecommerce.orderservice.outbox.OutboxWriter;
import com.ecommerce.orderservice.repository.OrderRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.ExecutionException;

@Service
public class OrderService {

    private final OrderRepository orderRepository;
    private final ProductClient productClient;
    private final OutboxWriter outboxWriter;

    public OrderService(OrderRepository orderRepository, ProductClient productClient, OutboxWriter outboxWriter) {
        this.orderRepository = orderRepository;
        this.productClient = productClient;
        this.outboxWriter = outboxWriter;
    }

    @Transactional
    public OrderResponse create(OrderRequest request) {
        ProductDto product = fetchProduct(request.productId());
        BigDecimal totalAmount = product.price().multiply(BigDecimal.valueOf(request.quantity()));

        Order order = Order.builder()
                .productId(request.productId())
                .quantity(request.quantity())
                .totalAmount(totalAmount)
                .status(OrderStatus.PENDING)
                .createdAt(Instant.now())
                .build();
        order = orderRepository.save(order);

        outboxWriter.append("ORDER", order.getId().toString(), "ORDER_CREATED",
                new OrderCreatedEvent(order.getId(), order.getProductId(), order.getQuantity(), order.getTotalAmount()));

        return toResponse(order);
    }

    public List<OrderResponse> findAll() {
        return orderRepository.findAll().stream().map(this::toResponse).toList();
    }

    public OrderResponse findById(Long id) {
        return toResponse(getEntityById(id));
    }

    private ProductDto fetchProduct(Long productId) {
        try {
            return productClient.getProduct(productId).get();
        } catch (ExecutionException e) {
            if (e.getCause() instanceof ProductServiceUnavailableException unavailable) {
                throw unavailable;
            }
            throw new ProductServiceUnavailableException(productId, e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ProductServiceUnavailableException(productId, e);
        }
    }

    private Order getEntityById(Long id) {
        return orderRepository.findById(id).orElseThrow(() -> new OrderNotFoundException(id));
    }

    private OrderResponse toResponse(Order order) {
        return new OrderResponse(order.getId(), order.getProductId(), order.getQuantity(),
                order.getTotalAmount(), order.getStatus(), order.getCreatedAt());
    }
}

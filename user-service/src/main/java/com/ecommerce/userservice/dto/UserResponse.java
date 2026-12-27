package com.ecommerce.userservice.dto;

public record UserResponse(
        Long id,
        String username,
        String email,
        String fullName
) {
}

package com.ecommerce.userservice.mapper;

import com.ecommerce.userservice.dto.UserRequest;
import com.ecommerce.userservice.dto.UserResponse;
import com.ecommerce.userservice.entity.User;
import org.springframework.stereotype.Component;

@Component
public class UserMapper {

    public User toEntity(UserRequest request) {
        return User.builder()
                .username(request.username())
                .email(request.email())
                .fullName(request.fullName())
                .build();
    }

    public void updateEntity(User user, UserRequest request) {
        user.setUsername(request.username());
        user.setEmail(request.email());
        user.setFullName(request.fullName());
    }

    public UserResponse toResponse(User user) {
        return new UserResponse(
                user.getId(),
                user.getUsername(),
                user.getEmail(),
                user.getFullName()
        );
    }
}

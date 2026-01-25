package com.wikistream.consumer.config;

import org.springframework.context.annotation.Configuration;
import org.springframework.messaging.simp.config.MessageBrokerRegistry;
import org.springframework.web.socket.config.annotation.EnableWebSocketMessageBroker;
import org.springframework.web.socket.config.annotation.StompEndpointRegistry;
import org.springframework.web.socket.config.annotation.WebSocketMessageBrokerConfigurer;

/**
 * WebSocket configuration with STOMP protocol.
 * 
 * - Endpoint "/ws" for client connections (with SockJS fallback)
 * - Topic prefix "/topic" for pub/sub messaging
 * - CORS allowed for all origins (required for React frontend)
 */
@Configuration
@EnableWebSocketMessageBroker
public class WebSocketConfig implements WebSocketMessageBrokerConfigurer {

    @Override
    public void configureMessageBroker(MessageBrokerRegistry registry) {
        // Enable simple in-memory broker for topics
        registry.enableSimpleBroker("/topic");
        
        // Prefix for messages FROM clients (not used in this app, but good practice)
        registry.setApplicationDestinationPrefixes("/app");
    }

    @Override
    public void registerStompEndpoints(StompEndpointRegistry registry) {
        // WebSocket endpoint - React app connects here
        registry.addEndpoint("/ws")
                .setAllowedOriginPatterns("*")  // Crucial for CORS with React
                .withSockJS();                   // Fallback for browsers without WebSocket
    }
}

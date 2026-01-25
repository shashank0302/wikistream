package com.wikistream.consumer.model;

/**
 * Represents a wiki edit event from Kafka.
 * Using Java Record for immutability and automatic getters.
 */
public record WikiRecord(
    String user,
    String server_name
) {}

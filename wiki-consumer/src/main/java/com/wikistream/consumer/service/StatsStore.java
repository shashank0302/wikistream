package com.wikistream.consumer.service;

import com.wikistream.consumer.model.WikiRecord;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Aggregates wiki edit counts by server_name and pushes stats via WebSocket.
 * 
 * Flow:
 * 1. KafkaListener receives WikiRecord from "wiki-edits" topic
 * 2. Increments count for that server_name in ConcurrentHashMap
 * 3. Every 1 second, scheduled task sends current counts to WebSocket
 * 4. Map is cleared after each push (showing edits-per-second, not cumulative)
 */
@Slf4j
@Service
public class StatsStore {

    private final ConcurrentHashMap<String, Integer> serverCounts = new ConcurrentHashMap<>();
    private final SimpMessagingTemplate messagingTemplate;

    public StatsStore(SimpMessagingTemplate messagingTemplate) {
        this.messagingTemplate = messagingTemplate;
    }

    /**
     * Kafka listener that processes incoming wiki edit events.
     * Thread-safe increment using ConcurrentHashMap.merge()
     */
    @KafkaListener(topics = "wiki-edits", groupId = "wiki-consumer-group")
    public void consumeWikiEdit(WikiRecord record) {
        if (record.server_name() != null) {
            serverCounts.merge(record.server_name(), 1, Integer::sum);
            log.debug("Received edit from {} on {}", record.user(), record.server_name());
        }
    }

    /**
     * Scheduled task that runs every 1 second.
     * Sends current aggregated counts to WebSocket subscribers, then clears the map.
     */
    @Scheduled(fixedRate = 1000)
    public void pushStatsToWebSocket() {
        if (!serverCounts.isEmpty()) {
            // Create a snapshot to send
            Map<String, Integer> snapshot = new HashMap<>(serverCounts);
            
            // Send to all subscribers of /topic/stats
            messagingTemplate.convertAndSend("/topic/stats", snapshot);
            log.info("Pushed stats: {} servers, {} total edits", 
                    snapshot.size(), 
                    snapshot.values().stream().mapToInt(Integer::intValue).sum());
            
            // Clear for next interval (edits-per-second, not cumulative)
            serverCounts.clear();
        }
    }
}

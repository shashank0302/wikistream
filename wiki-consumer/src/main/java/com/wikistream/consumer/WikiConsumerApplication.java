package com.wikistream.consumer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class WikiConsumerApplication {

    public static void main(String[] args) {
        SpringApplication.run(WikiConsumerApplication.class, args);
    }
}

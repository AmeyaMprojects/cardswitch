package dev.cardswitch.settlement;

import com.fasterxml.jackson.core.JsonProcessingException;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class KafkaConfig {

    /**
     * Creates the topics at startup. Otherwise, on a new cluster, the consumers
     * subscribe before the first event creates them and may not notice the
     * topics for minutes.
     */
    @Bean
    KafkaAdmin.NewTopics topics() {
        return new KafkaAdmin.NewTopics(
                TopicBuilder.name("auth.approved").partitions(6).build(),
                TopicBuilder.name("auth.reversed").partitions(6).build());
    }

    /**
     * Spring's default skips a message after ten quick failures, so a short
     * database outage would silently drop charges from settlement. Instead,
     * keep retrying, and move only messages that can never succeed (bad JSON,
     * bad IDs) to a dead-letter topic.
     */
    @Bean
    DefaultErrorHandler errorHandler(KafkaTemplate<String, String> kafka) {
        var handler = new DefaultErrorHandler(new DeadLetterPublishingRecoverer(kafka),
                new FixedBackOff(1_000, FixedBackOff.UNLIMITED_ATTEMPTS));
        handler.addNotRetryableExceptions(JsonProcessingException.class, IllegalArgumentException.class,
                NullPointerException.class, DataIntegrityViolationException.class);
        return handler;
    }
}

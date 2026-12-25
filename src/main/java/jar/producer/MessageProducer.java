package jar.producer;


import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.ExecutionException;

@Component
public class MessageProducer {

    private static final Logger log = LoggerFactory.getLogger(MessageProducer.class);

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final String outputTopic;

    public MessageProducer(
            KafkaTemplate<String, String> kafkaTemplate,
            @Value("${app.kafka.topics.output}") String outputTopic) {
        this.kafkaTemplate = kafkaTemplate;
        this.outputTopic = outputTopic;
    }

    public void publish(String key, String enrichedJsonPayload) {
        try {
            var result = kafkaTemplate.send(outputTopic, key, enrichedJsonPayload).get();
            log.info("Published enriched message key={} to topic={} partition={}",
                    key, outputTopic, result.getRecordMetadata().partition());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.error("Interrupted while publishing key={} to topic={}", key, outputTopic, e);
            throw new IllegalStateException("Interrupted while publishing enriched message", e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause() == null ? e : e.getCause();
            log.error("Failed to publish key={} to topic={}", key, outputTopic, cause);
            throw new IllegalStateException("Failed to publish enriched message", cause);
        }
    }
}

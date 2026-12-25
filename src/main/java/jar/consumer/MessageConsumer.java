package jar.consumer;

import jar.service.EnrichmentService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class MessageConsumer {

    private static final Logger log = LoggerFactory.getLogger(MessageConsumer.class);
    private final EnrichmentService enrichmentService;

    public MessageConsumer(EnrichmentService enrichmentService) {
        this.enrichmentService = enrichmentService;
    }

    @KafkaListener(topics = "${app.kafka.topics.input}", groupId = "${spring.kafka.consumer.group-id}")
    public void consume(ConsumerRecord<String, String> record) {
        log.info("Consumed record key={} partition={} offset={} value={}",
                record.key(), record.partition(), record.offset(), record.value());
        enrichmentService.processRawMessage(record.key(), record.value());
    }
}

package jar.producer;

import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class MessageProducerTest {

    @Test
    void propagatesKafkaPublishFailureToTheConsumer() {
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);
        CompletableFuture<SendResult<String, String>> failedSend = new CompletableFuture<>();
        failedSend.completeExceptionally(new IllegalStateException("Broker unavailable"));
        when(kafkaTemplate.send("enriched-events-topic", "event-1", "{\"ok\":true}"))
                .thenReturn(failedSend);
        MessageProducer producer = new MessageProducer(kafkaTemplate, "enriched-events-topic");

        assertThrows(IllegalStateException.class,
                () -> producer.publish("event-1", "{\"ok\":true}"));

        verify(kafkaTemplate).send("enriched-events-topic", "event-1", "{\"ok\":true}");
    }
}

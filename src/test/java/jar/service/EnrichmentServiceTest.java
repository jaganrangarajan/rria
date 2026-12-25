package jar.service;

import jar.config.EnrichmentProperties;
import jar.config.EnrichmentProperties.EnrichmentRule;
import jar.producer.MessageProducer;
import jar.repository.MongoRepository;
import jar.repository.RedisCacheRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.QueryTimeoutException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class EnrichmentServiceTest {

    @Mock
    private RedisCacheRepository redisRepository;

    @Mock
    private MongoRepository mongoRepository;

    @Mock
    private MessageProducer messageProducer;

    private EnrichmentProperties properties;
    private JsonMapper jsonMapper;
    private EnrichmentService enrichmentService;

    @BeforeEach
    void setUp() {
        jsonMapper = JsonMapper.builder().build();

        EnrichmentRule rule = new EnrichmentRule();
        rule.setName("legalEntityRule");
        rule.setSourceJsonPath("/legalId");
        rule.setTargetNodeName("legalEntityDetails");
        rule.setRedisKeyPrefix("ref:legal");
        rule.setMongoCollection("INGEST_REF_LEGAL_ENTITIES");
        rule.setMongoLookupField("_id");
        rule.setRedisTtlMinutes(60);

        properties = new EnrichmentProperties();
        properties.setTargetCollection("ENRICHED_TRADES");
        properties.setRules(List.of(rule));

        enrichmentService = new EnrichmentService(
                properties,
                redisRepository,
                mongoRepository,
                messageProducer,
                jsonMapper
        );
    }

    @Test
    void processRawMessage_redisCacheHit_enrichesSavesAndPublishes() {
        String rawPayload = """
                {"tradeId": "T-100", "legalId": "LE-01"}
                """;
        String cachedRefJson = """
                {"name": "Acme Corp", "country": "US"}
                """;

        when(redisRepository.getJson("ref:legal", "LE-01"))
                .thenReturn(Optional.of(cachedRefJson));

        enrichmentService.processRawMessage("T-100", rawPayload);

        // Verify MongoDB lookup was skipped on cache hit
        verify(mongoRepository, never()).findReferenceAsJson(anyString(), anyString(), anyString());

        // Capture persisted JSON and verify enriched structure
        ArgumentCaptor<String> jsonCaptor = ArgumentCaptor.forClass(String.class);
        verify(mongoRepository).saveEnrichedJson(eq("ENRICHED_TRADES"), jsonCaptor.capture());
        verify(messageProducer).publish(eq("T-100"), eq(jsonCaptor.getValue()));

        JsonNode resultNode = jsonMapper.readTree(jsonCaptor.getValue());
        assertEquals("T-100", resultNode.path("tradeId").asString());
        assertEquals("Acme Corp", resultNode.path("legalEntityDetails").path("name").asString());
        assertFalse(resultNode.path("_enrichedAt").isMissingNode());
    }

    @Test
    void processRawMessage_redisCacheMiss_fallsBackToMongoAndCachesResult() {
        String rawPayload = """
                {"tradeId": "T-200", "legalId": "LE-02"}
                """;
        String mongoRefJson = """
                {"name": "Global Holdings", "country": "UK"}
                """;

        when(redisRepository.getJson("ref:legal", "LE-02"))
                .thenReturn(Optional.empty());
        when(mongoRepository.findReferenceAsJson("INGEST_REF_LEGAL_ENTITIES", "_id", "LE-02"))
                .thenReturn(Optional.of(mongoRefJson));

        enrichmentService.processRawMessage("T-200", rawPayload);

        // Verify result was written back to Redis cache with configured TTL
        verify(redisRepository).putJson("ref:legal", "LE-02", mongoRefJson, 60);

        ArgumentCaptor<String> jsonCaptor = ArgumentCaptor.forClass(String.class);
        verify(mongoRepository).saveEnrichedJson(eq("ENRICHED_TRADES"), jsonCaptor.capture());
        verify(messageProducer).publish(eq("T-200"), eq(jsonCaptor.getValue()));

        JsonNode resultNode = jsonMapper.readTree(jsonCaptor.getValue());
        assertEquals("Global Holdings", resultNode.path("legalEntityDetails").path("name").asString());
    }

    @Test
    void processRawMessage_redisUnavailable_fallsBackGracefullyToMongo() {
        String rawPayload = """
                {"tradeId": "T-300", "legalId": "LE-03"}
                """;
        String mongoRefJson = """
                {"name": "Resilient Ltd"}
                """;

        when(redisRepository.getJson("ref:legal", "LE-03"))
                .thenThrow(new QueryTimeoutException("Redis connection timed out"));
        when(mongoRepository.findReferenceAsJson("INGEST_REF_LEGAL_ENTITIES", "_id", "LE-03"))
                .thenReturn(Optional.of(mongoRefJson));

        enrichmentService.processRawMessage("T-300", rawPayload);

        ArgumentCaptor<String> jsonCaptor = ArgumentCaptor.forClass(String.class);
        verify(mongoRepository).saveEnrichedJson(eq("ENRICHED_TRADES"), jsonCaptor.capture());
        verify(messageProducer).publish(eq("T-300"), eq(jsonCaptor.getValue()));

        JsonNode resultNode = jsonMapper.readTree(jsonCaptor.getValue());
        assertEquals("Resilient Ltd", resultNode.path("legalEntityDetails").path("name").asString());
    }

    @Test
    void processRawMessage_missingLookupField_skipsRuleAndStillPersists() {
        String rawPayload = """
                {"tradeId": "T-400"}
                """;

        enrichmentService.processRawMessage("T-400", rawPayload);

        verifyNoInteractions(redisRepository);
        verify(mongoRepository, never()).findReferenceAsJson(anyString(), anyString(), anyString());

        ArgumentCaptor<String> jsonCaptor = ArgumentCaptor.forClass(String.class);
        verify(mongoRepository).saveEnrichedJson(eq("ENRICHED_TRADES"), jsonCaptor.capture());
        verify(messageProducer).publish(eq("T-400"), eq(jsonCaptor.getValue()));

        JsonNode resultNode = jsonMapper.readTree(jsonCaptor.getValue());
        assertTrue(resultNode.path("legalEntityDetails").isMissingNode());
        assertFalse(resultNode.path("_enrichedAt").isMissingNode());
    }

    @Test
    void processRawMessage_invalidJsonPayload_throwsIllegalArgumentException() {
        String malformedJson = "{not-valid-json";

        assertThrows(IllegalArgumentException.class,
                () -> enrichmentService.processRawMessage("T-500", malformedJson));

        verifyNoInteractions(mongoRepository, messageProducer);
    }

    @Test
    void processRawMessage_blankPayload_throwsIllegalArgumentException() {
        assertThrows(IllegalArgumentException.class,
                () -> enrichmentService.processRawMessage("T-600", "   "));

        verifyNoInteractions(redisRepository, mongoRepository, messageProducer);
    }
}

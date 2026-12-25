package jar.service;

import jar.config.EnrichmentProperties;
import jar.config.EnrichmentProperties.EnrichmentRule;
import jar.producer.MessageProducer;
import jar.repository.MongoRepository;
import jar.repository.RedisCacheRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Service;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import java.time.Instant;
import java.util.Optional;

@Service
public class EnrichmentService {

    private static final Logger log = LoggerFactory.getLogger(EnrichmentService.class);

    private final EnrichmentProperties properties;
    private final RedisCacheRepository redisRepository;
    private final MongoRepository mongoRepository;
    private final MessageProducer messageProducer;
    private final JsonMapper jsonMapper;

    public EnrichmentService(
            EnrichmentProperties properties,
            RedisCacheRepository redisRepository,
            MongoRepository mongoRepository,
            MessageProducer messageProducer,
            JsonMapper jsonMapper) {
        this.properties = properties;
        this.redisRepository = redisRepository;
        this.mongoRepository = mongoRepository;
        this.messageProducer = messageProducer;
        this.jsonMapper = jsonMapper;
    }

    public void processRawMessage(String messageKey, String rawJsonPayload) {
        if (rawJsonPayload == null || rawJsonPayload.isBlank()) {
            throw new IllegalArgumentException("Expected a non-empty JSON object payload");
        }

        try {
            JsonNode rootNode = jsonMapper.readTree(rawJsonPayload);
            if (!(rootNode instanceof ObjectNode mutablePayload)) {
                String nodeType = rootNode == null ? "no JSON value" : rootNode.getNodeType().toString();
                throw new IllegalArgumentException("Expected JSON object payload, received: " + nodeType);
            }

            // 1. Execute every configured enrichment rule dynamically
            for (EnrichmentRule rule : properties.getRules()) {
                JsonNode lookupKeyNode = mutablePayload.at(rule.getSourceJsonPath());

                if (lookupKeyNode.isMissingNode() || lookupKeyNode.isNull()) {
                    log.debug("Skipping rule '{}': path '{}' not present in payload",
                            rule.getName(), rule.getSourceJsonPath());
                    continue;
                }

                String lookupId = lookupKeyNode.asString(null);
                if (lookupId == null || lookupId.isBlank()) {
                    log.debug("Skipping rule '{}': path '{}' has no scalar lookup key",
                            rule.getName(), rule.getSourceJsonPath());
                    continue;
                }
                Optional<JsonNode> referenceData = fetchWithCacheAside(rule, lookupId);

                if (referenceData.isPresent()) {
                    mutablePayload.set(rule.getTargetNodeName(), referenceData.get());
                } else {
                    log.warn("No reference data found for rule '{}' with key={}", rule.getName(), lookupId);
                }
            }

            mutablePayload.put("_enrichedAt", Instant.now().toString());
            String finalEnrichedJson = jsonMapper.writeValueAsString(mutablePayload);
            log.info("final enriched message: " + finalEnrichedJson);

            // 3. Persist dynamically to target MongoDB collection
            mongoRepository.saveEnrichedJson(properties.getTargetCollection(), finalEnrichedJson);
            log.info("Message published to MongoDB collection '{}'", properties.getTargetCollection());

            // 4. Publish enriched JSON string to downstream Kafka topic
            messageProducer.publish(messageKey, finalEnrichedJson);
            log.info("Message published to downstream Kafka topic with key={}", messageKey);

        } catch (JacksonException e) {
            throw new IllegalArgumentException("Invalid JSON payload received from Kafka", e);
        }
    }

    private Optional<JsonNode> fetchWithCacheAside(EnrichmentRule rule, String lookupId) {
        try {
            Optional<String> cached = redisRepository.getJson(rule.getRedisKeyPrefix(), lookupId);
            if (cached.isPresent()) {
                try {
                    JsonNode cachedNode = jsonMapper.readTree(cached.get());
                    if (cachedNode != null && cachedNode.isObject()) {
                        return Optional.of(cachedNode);
                    }
                    log.warn("Ignoring non-object reference data in Redis for rule '{}' and key={}",
                            rule.getName(), lookupId);
                } catch (JacksonException e) {
                    log.warn("Ignoring invalid JSON in Redis for rule '{}' and key={}",
                            rule.getName(), lookupId, e);
                }
            }
        } catch (DataAccessException e) {
            log.warn("Redis unavailable for rule '{}' and key={}; falling back to MongoDB.",
                    rule.getName(), lookupId, e);
        }

        // Fallback to MongoDB on cache miss
        log.info("Querying MongoDB collection '{}' for rule '{}' and key={}.",
                rule.getMongoCollection(), rule.getName(), lookupId);

        Optional<String> fromMongo = mongoRepository.findReferenceAsJson(
                rule.getMongoCollection(),
                rule.getMongoLookupField(),
                lookupId
        );

        if (fromMongo.isEmpty()) {
            return Optional.empty();
        }

        JsonNode mongoNode;
        try {
            mongoNode = jsonMapper.readTree(fromMongo.get());
        } catch (JacksonException e) {
            throw new IllegalStateException("MongoDB returned invalid reference JSON for rule '"
                    + rule.getName() + "' and key=" + lookupId, e);
        }
        if (mongoNode == null || !mongoNode.isObject()) {
            throw new IllegalStateException("MongoDB returned non-object reference data for rule '"
                    + rule.getName() + "' and key=" + lookupId);
        }

        try {
            redisRepository.putJson(
                    rule.getRedisKeyPrefix(),
                    lookupId,
                    fromMongo.get(),
                    rule.getRedisTtlMinutes()
            );
        } catch (DataAccessException e) {
            log.warn("Unable to cache MongoDB reference data for rule '{}' and key={}.",
                    rule.getName(), lookupId, e);
        }

        return Optional.of(mongoNode);
    }
}

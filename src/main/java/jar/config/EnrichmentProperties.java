package jar.config;


import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;
import org.springframework.validation.annotation.Validated;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.Positive;
import java.util.ArrayList;
import java.util.List;

@Configuration
@ConfigurationProperties(prefix = "app.enrichment")
@Validated
public class EnrichmentProperties {

    @NotBlank
    private String targetCollection;

    @Valid
    @NotEmpty
    private List<EnrichmentRule> rules = new ArrayList<>();

    public String getTargetCollection() { return targetCollection; }
    public void setTargetCollection(String targetCollection) { this.targetCollection = targetCollection; }
    public List<EnrichmentRule> getRules() { return rules; }
    public void setRules(List<EnrichmentRule> rules) { this.rules = rules; }

    public static class EnrichmentRule {
        @NotBlank
        private String name;
        @NotBlank
        private String sourceJsonPath;
        @NotBlank
        private String redisKeyPrefix;
        @Positive
        private long redisTtlMinutes = 60;
        @NotBlank
        private String mongoCollection;
        @NotBlank
        private String mongoLookupField;
        @NotBlank
        private String targetNodeName;

        // Getters and Setters
        public String getName() { return name; }
        public void setName(String name) { this.name = name; }
        public String getSourceJsonPath() { return sourceJsonPath; }
        public void setSourceJsonPath(String sourceJsonPath) { this.sourceJsonPath = sourceJsonPath; }
        public String getRedisKeyPrefix() { return redisKeyPrefix; }
        public void setRedisKeyPrefix(String redisKeyPrefix) { this.redisKeyPrefix = redisKeyPrefix; }
        public long getRedisTtlMinutes() { return redisTtlMinutes; }
        public void setRedisTtlMinutes(long redisTtlMinutes) { this.redisTtlMinutes = redisTtlMinutes; }
        public String getMongoCollection() { return mongoCollection; }
        public void setMongoCollection(String mongoCollection) { this.mongoCollection = mongoCollection; }
        public String getMongoLookupField() { return mongoLookupField; }
        public void setMongoLookupField(String mongoLookupField) { this.mongoLookupField = mongoLookupField; }
        public String getTargetNodeName() { return targetNodeName; }
        public void setTargetNodeName(String targetNodeName) { this.targetNodeName = targetNodeName; }
    }
}

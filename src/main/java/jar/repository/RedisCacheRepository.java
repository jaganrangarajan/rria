package jar.repository;


import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Repository;

import java.time.Duration;
import java.util.Optional;

@Repository
public class RedisCacheRepository {

    private final StringRedisTemplate redisTemplate;

    public RedisCacheRepository(StringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
    }

    public Optional<String> getJson(String keyPrefix, String lookupId) {
        String rawJson = redisTemplate.opsForValue().get(keyPrefix + lookupId);
        Optional<String> result = Optional.ofNullable(rawJson); //Returns Optional.of(value) or Optional.empty()
        //String finalValue = result.orElse("default value");
        return result;
    }

    public void putJson(String keyPrefix, String lookupId, String jsonPayload, long ttlMinutes) {
        redisTemplate.opsForValue().set(
                keyPrefix + lookupId,
                jsonPayload,
                Duration.ofMinutes(ttlMinutes)
        );
    }
}

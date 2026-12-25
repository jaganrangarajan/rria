package jar.config;


import org.springframework.context.annotation.Configuration;
import org.springframework.data.mongodb.config.EnableMongoAuditing;

@Configuration
@EnableMongoAuditing
public class MongoConfig {
    // Spring Boot auto-configures MongoTemplate using spring.data.mongodb.uri
}

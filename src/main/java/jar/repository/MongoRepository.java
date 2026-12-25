package jar.repository;


import org.bson.Document;
import org.bson.json.JsonMode;
import org.bson.json.JsonWriterSettings;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.stereotype.Repository;


import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


@Repository
public class MongoRepository {

     private static final Logger log = LoggerFactory.getLogger(MongoRepository.class);

    private static final JsonWriterSettings RELAXED_JSON =
            JsonWriterSettings.builder().outputMode(JsonMode.RELAXED).build();

    private final MongoTemplate mongoTemplate;

    public MongoRepository(MongoTemplate mongoTemplate) {
        this.mongoTemplate = mongoTemplate;
    }

    public Optional<String> findReferenceAsJson(String collectionName, String fieldName, String lookupValue) {
        Query query = new Query(Criteria.where(fieldName).is(lookupValue));
        // Exclude internal MongoDB _id from the cached reference JSON if desired
        query.fields().exclude("_id");

        log.info("Mongo lookup: database={}, collection={}, field={}, value={}",
                mongoTemplate.getDb().getName(),
                collectionName,
                fieldName,
                lookupValue);

        Document doc = mongoTemplate.findOne(query, Document.class, collectionName);
        
        log.info("Mongo lookup result: {}", doc);

        return Optional.ofNullable(doc).map(d -> d.toJson(RELAXED_JSON));
    }

    public void saveEnrichedJson(String targetCollection, String enrichedJson) {
        Document document = Document.parse(enrichedJson);
        mongoTemplate.save(document, targetCollection);
    }
}

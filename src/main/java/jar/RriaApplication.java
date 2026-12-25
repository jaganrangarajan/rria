package jar;

import java.util.Locale;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;

import org.bson.Document;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.CompositePropertySource;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.EnumerablePropertySource;
import org.springframework.core.env.PropertySource;
import org.springframework.dao.DataAccessException;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jms.core.JmsTemplate;

import com.solacesystems.jcsmp.BytesXMLMessage;
import com.solacesystems.jcsmp.ConsumerFlowProperties;
import com.solacesystems.jcsmp.DeliveryMode;
import com.solacesystems.jcsmp.FlowReceiver;
import com.solacesystems.jcsmp.JCSMPException;
import com.solacesystems.jcsmp.JCSMPFactory;
import com.solacesystems.jcsmp.JCSMPProperties;
import com.solacesystems.jcsmp.JCSMPSession;
import com.solacesystems.jcsmp.JCSMPStreamingPublishEventHandler;
import com.solacesystems.jcsmp.Queue;
import com.solacesystems.jcsmp.SpringJCSMPFactory;
import com.solacesystems.jcsmp.TextMessage;
import com.solacesystems.jcsmp.XMLMessageProducer;

import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.annotation.Configuration;


@SpringBootApplication
public class RriaApplication {

	private static final Logger logger = LoggerFactory.getLogger(RriaApplication.class);
	private static final String TEST_QUEUE = "test-queue";
	private static final int QUEUE_DRAIN_IDLE_TIMEOUT_MILLIS = (int) TimeUnit.SECONDS.toMillis(2);
	private static final Pattern URL_USER_INFO = Pattern.compile("//[^/@]+@");
	private static final Pattern QUERY_SECRET = Pattern.compile(
			"(?i)([?&;](?:password|passwd|pwd|token|secret|access[_-]?key|api[_-]?key)=)[^&;]*");

	public static void main(String[] args) {
		ConfigurableApplicationContext context = SpringApplication.run(RriaApplication.class, args);
		//LegalEntityRawJsonCacheService cacheService = context.getBean(LegalEntityRawJsonCacheService.class);
        //Optional<String> json = cacheService.getLegalEntityJson("LE-987654321");
        //json.ifPresent(data -> System.out.println("Fetched JSON: " + data));
	}


    @Bean
    public CommandLineRunner verifyKafkaConfig(KafkaProperties kafkaProperties) {
        return args -> {
            System.out.println("Loaded Kafka Bootstrap Servers: " + kafkaProperties.getBootstrapServers());
            System.out.println("Loaded Consumer Group ID: " + kafkaProperties.getConsumer().getGroupId());
        };
    }

	@Bean
    public CommandLineRunner testIbmMqConnection(JmsTemplate jmsTemplate, @Value("${app.mq.outbound-queue-name}") String outboundQueue) {
        return args -> {
            String queueName = outboundQueue; //"DEV.QUEUE.1";
            String testPayload = "Hello from Spring Boot 4 to IBM MQ!";

            // 1. Send a test message to DEV.QUEUE.1
            System.out.println("Sending message to IBM MQ...");
            jmsTemplate.convertAndSend(queueName, testPayload);
            System.out.println("Sent: " + testPayload);

            // 2. Receive the message back (set a 5-second timeout so it doesn't hang)
            jmsTemplate.setReceiveTimeout(5000);
            String received = (String) jmsTemplate.receiveAndConvert(queueName);
            System.out.println("Received from IBM MQ: " + received);
        };
    }

	
	/* 
	@Bean
	ApplicationRunner logConfigServerProperties(ConfigurableEnvironment environment) {
		return args -> {
			boolean found = false;
			for (PropertySource<?> propertySource : environment.getPropertySources()) {
				found |= logConfigServerProperties(propertySource, false);
			}
			if (!found) {
				logger.info("No connection strings or supported credential properties were returned by Spring Cloud Config.");
			}
		};
	}

	@Bean
	ApplicationRunner testRedisConnection(StringRedisTemplate redisTemplate) {
		return args -> {
			try {
				String response = redisTemplate.execute((RedisCallback<String>) connection -> connection.ping());
				if ("PONG".equalsIgnoreCase(response)) {
					logger.info("Redis connectivity test succeeded: {}", response);
					redisTemplate.opsForValue().set("test1", "test2");
					logger.info("Redis test key written: test1=test2");
				} else {
					logger.error("Redis connectivity test failed: expected PONG but received {}.", response);
				}
			} catch (DataAccessException e) {
				logger.error("Redis connectivity test failed.", e);
			}
		};
	}

	@Bean
	ApplicationRunner testMongoDbConnection(MongoTemplate mongoTemplate) {
		return args -> {
			try {
				Document response = mongoTemplate.executeCommand(new Document("ping", 1));
				Object status = response.get("ok");
				if (status instanceof Number ok && ok.doubleValue() == 1.0) {
					logger.info("MongoDB connectivity test succeeded.");
				} else {
					logger.error("MongoDB connectivity test failed: unexpected ping response {}.", response);
				}
			} catch (DataAccessException e) {
				logger.error("MongoDB connectivity test failed.", e);
			}
		};
	}

	private static boolean logConfigServerProperties(PropertySource<?> propertySource, boolean fromConfigServer) {
		boolean isConfigServerSource = fromConfigServer
				|| propertySource.getName().toLowerCase(Locale.ROOT).contains("configserver");
		boolean found = false;

		if (propertySource instanceof CompositePropertySource composite) {
			for (PropertySource<?> nestedSource : composite.getPropertySources()) {
				found |= logConfigServerProperties(nestedSource, isConfigServerSource);
			}
		} else if (isConfigServerSource && propertySource instanceof EnumerablePropertySource<?> enumerable) {
			for (String propertyName : enumerable.getPropertyNames()) {
				if (isConnectionStringProperty(propertyName) || isCredentialProperty(propertyName)) {
					Object value = propertySource.getProperty(propertyName);
					if (value != null) {
						logger.info("Config Server property {}={}", propertyName,
								formatConfigPropertyValue(propertyName, value.toString()));
						found = true;
					}
				}
			}
		}
		return found;
	}

	*/

	static boolean isConnectionStringProperty(String propertyName) {
		String normalizedName = propertyName.toLowerCase(Locale.ROOT);
		return normalizedName.contains("connectionstring")
				|| normalizedName.contains("connection-string")
				|| normalizedName.endsWith(".url")
				|| normalizedName.endsWith(".uri")
				|| normalizedName.endsWith(".jdbcurl")
				|| normalizedName.endsWith(".jdbc-url");
	}

	private static boolean isCredentialProperty(String propertyName) {
		return propertyName.equalsIgnoreCase("mongodb_user")
				|| propertyName.equalsIgnoreCase("mongodb_password")
				|| propertyName.equalsIgnoreCase("solace_user")
				|| propertyName.equalsIgnoreCase("solace_password");
	}

	static String formatConfigPropertyValue(String propertyName, String value) {
		if (propertyName.equalsIgnoreCase("mongodb_password")
				|| propertyName.equalsIgnoreCase("solace_password")) {
			return "****";
		}
		return isConnectionStringProperty(propertyName) ? redactCredentials(value) : value;
	}

	static String redactCredentials(String connectionString) {
		return QUERY_SECRET.matcher(URL_USER_INFO.matcher(connectionString).replaceAll("//****@"))
				.replaceAll("$1****");
	}

	/*
	@Bean
	ApplicationRunner consumeTestQueue(SpringJCSMPFactory solaceFactory) {
		return args -> {
			if (args.containsOption("consume-solace-queue")) {
				consumeAllMessages(solaceFactory, TEST_QUEUE);
			}
		};
	}

	private static void consumeAllMessages(SpringJCSMPFactory solaceFactory, String queueName) throws Exception {
		JCSMPSession session = solaceFactory.createSession();
		FlowReceiver receiver = null;
		try {
			session.connect();
			Queue queue = JCSMPFactory.onlyInstance().createQueue(queueName);
			ConsumerFlowProperties flowProperties = new ConsumerFlowProperties()
					.setEndpoint(queue)
					.setAckMode(JCSMPProperties.SUPPORTED_MESSAGE_ACK_CLIENT);
			receiver = session.createFlow(null, flowProperties);
			receiver.start();

			int consumedCount = 0;
			BytesXMLMessage message;
			while ((message = receiver.receive(QUEUE_DRAIN_IDLE_TIMEOUT_MILLIS)) != null) {
				message.ackMessage();
				consumedCount++;
			}
			logger.info("Consumed and acknowledged {} messages from Solace queue {}.", consumedCount, queueName);
		} finally {
			try {
				if (receiver != null && !receiver.isClosed()) {
					receiver.closeSync();
				}
			} finally {
				if (!session.isClosed()) {
					session.closeSession();
				}
			}
		}
	}

	@Bean
	public CommandLineRunner testSolaceConnection(SpringJCSMPFactory solaceFactory) {
		return args -> {
			for (String argument : args) {
				if ("--consume-solace-queue".equals(argument)) {
					return;
				}
			}

			JCSMPSession session = null;
			XMLMessageProducer producer = null;
			try {
				session = solaceFactory.createSession();
				session.connect();

				CountDownLatch publishConfirmation = new CountDownLatch(1);
				AtomicReference<JCSMPException> publishError = new AtomicReference<>();
				producer = session.getMessageProducer(new JCSMPStreamingPublishEventHandler() {
					@Override
					public void handleError(String messageId, JCSMPException cause, long timestamp) {
						publishError.set(cause);
						publishConfirmation.countDown();
					}

					@Override
					public void responseReceived(String messageId) {
						publishConfirmation.countDown();
					}
				});

				TextMessage message = producer.createTextMessage();
				message.setText("RRIA Solace connection test");
				message.setDeliveryMode(DeliveryMode.PERSISTENT);
				Queue destination = JCSMPFactory.onlyInstance().createQueue("test-queue");
				producer.send(message, destination);

				boolean confirmed;
				try {
					confirmed = publishConfirmation.await(10, TimeUnit.SECONDS);
				} catch (InterruptedException e) {
					Thread.currentThread().interrupt();
					throw e;
				}
				if (!confirmed) {
					throw new IllegalStateException("Timed out waiting for Solace to confirm the test message.");
				}
				if (publishError.get() != null) {
					throw new IllegalStateException("Solace failed to publish the test message.", publishError.get());
				}

				logger.info("Successfully sent a test message to Solace queue test-queue.");
			} finally {
				if (producer != null && !producer.isClosed()) {
					producer.close();
				}
				if (session != null && !session.isClosed()) {
					session.closeSession();
				}
			}
		};
	}


	*/
	
}

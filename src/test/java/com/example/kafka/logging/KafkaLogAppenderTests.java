package com.example.kafka.logging;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.util.LogbackMDCAdapter;
import com.example.kafka.common.Topics;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import org.springframework.boot.logging.logback.StructuredLogEncoder;
import org.springframework.core.env.Environment;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.test.json.JsonContent;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@EmbeddedKafka(partitions = 1, topics = Topics.LOGS)
class KafkaLogAppenderTests {

	@Test
	@DisplayName("로그를 ECS 형식의 JSON으로 보내고, 로그 전송용 프로듀서가 남긴 로그는 보내지 않는다")
	void sendLogs(EmbeddedKafkaBroker broker) throws Exception {
		LoggerContext context = new LoggerContext();
		context.setMDCAdapter(new LogbackMDCAdapter());
		context.putObject(Environment.class.getName(),
				new MockEnvironment().withProperty("spring.application.name", "log-test"));
		Logger logger = context.getLogger("test.Logger");
		logger.addAppender(startAppender(context, broker.getBrokersAsString()));

		Thread producerThread = new Thread(() -> logger.warn("보내면 안 되는 로그"),
				"kafka-producer-network-thread | log-appender");
		producerThread.start();
		producerThread.join();
		logger.error("처리 실패", new IllegalStateException("원인"));
		context.stop();

		List<String> logs = readAll(broker);
		assertThat(logs).hasSize(1);
		assertThat(new JsonContent(logs.get(0))).hasPathSatisfying("$.message", (it) -> it.assertThat().isEqualTo("처리 실패"))
			.hasPathSatisfying("$.log.level", (it) -> it.assertThat().isEqualTo("ERROR"))
			.hasPathSatisfying("$.service.name", (it) -> it.assertThat().isEqualTo("log-test"))
			.hasPathSatisfying("$.error.message", (it) -> it.assertThat().isEqualTo("원인"))
			.hasPath("$.@timestamp");
	}

	private static KafkaLogAppender startAppender(LoggerContext context, String bootstrapServers) {
		StructuredLogEncoder encoder = new StructuredLogEncoder();
		encoder.setContext(context);
		encoder.setFormat("ecs");
		encoder.start();
		KafkaLogAppender appender = new KafkaLogAppender();
		appender.setContext(context);
		appender.setBootstrapServers(bootstrapServers);
		appender.setTopic(Topics.LOGS);
		appender.setEncoder(encoder);
		appender.start();
		return appender;
	}

	private static List<String> readAll(EmbeddedKafkaBroker broker) {
		Map<String, Object> config = KafkaTestUtils.consumerProps(broker, "log-appender-test", true);
		List<String> values = new ArrayList<>();
		try (var consumer = new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer())) {
			broker.consumeFromAnEmbeddedTopic(consumer, Topics.LOGS);
			await().during(Duration.ofSeconds(1)).until(() -> {
				consumer.poll(Duration.ofMillis(100)).forEach((record) -> values.add(record.value()));
				return !values.isEmpty();
			});
		}
		return values;
	}

}

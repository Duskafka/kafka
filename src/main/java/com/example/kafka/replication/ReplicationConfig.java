package com.example.kafka.replication;

import java.util.List;
import java.util.Map;

import com.example.kafka.common.Topics;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.config.TopicConfig;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;

/**
 * 브로커가 3대 필요하므로 cluster 프로필을 켰을 때만 동작한다.
 */
@Configuration(proxyBeanMethods = false)
@Profile("cluster")
public class ReplicationConfig {

	static final String ACKS_0 = "acks0KafkaTemplate";

	static final String ACKS_1 = "acks1KafkaTemplate";

	static final String ACKS_ALL = "acksAllKafkaTemplate";

	/**
	 * 복제본을 둘 브로커를 직접 정한다. 첫 번째 브로커가 처음 리더가 되므로, 실습할 때 항상 1번 브로커부터 멈추면 된다.
	 * <p>
	 * 보통은 복제본 수만 정하고 어느 브로커에 둘지는 Kafka에 맡긴다.
	 */
	@Bean
	NewTopic replicationTopic(@Value("${example.replication.brokers}") List<Integer> brokers) {
		return TopicBuilder.name(Topics.REPLICATION)
			.assignReplicas(0, brokers)
			.config(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "2")
			.build();
	}

	/** 응답을 기다리지 않는다. 가장 빠르지만 저장됐는지 알 수 없다. */
	@Bean(name = ACKS_0, defaultCandidate = false)
	KafkaTemplate<String, String> acks0KafkaTemplate(ProducerFactory<String, String> producerFactory) {
		return template(producerFactory, "0");
	}

	/** 리더가 저장하면 성공으로 본다. 복제되기 전에 리더가 죽으면 메시지가 사라진다. */
	@Bean(name = ACKS_1, defaultCandidate = false)
	KafkaTemplate<String, String> acks1KafkaTemplate(ProducerFactory<String, String> producerFactory) {
		return template(producerFactory, "1");
	}

	/** ISR의 모든 복제본이 저장해야 성공으로 본다. ISR이 min.insync.replicas보다 적으면 리더가 전송을 거부한다. */
	@Bean(name = ACKS_ALL, defaultCandidate = false)
	KafkaTemplate<String, String> acksAllKafkaTemplate(ProducerFactory<String, String> producerFactory) {
		return template(producerFactory, "all");
	}

	private static KafkaTemplate<String, String> template(ProducerFactory<String, String> producerFactory,
			String acks) {
		// 실패해도 기본값은 2분 동안 재시도한다. 실습에서 결과를 빨리 볼 수 있도록 10초로 줄였다.
		// 재시도 횟수(retries)를 줄이면 안 된다. 횟수를 다 쓰고 실패하면, 브로커가 복구된 뒤 첫 전송이 OutOfOrderSequenceException으로 실패한다.
		return new KafkaTemplate<>(producerFactory,
				Map.of(ProducerConfig.ACKS_CONFIG, acks, ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 3000,
						ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 10000, ProducerConfig.MAX_BLOCK_MS_CONFIG, 10000));
	}

}

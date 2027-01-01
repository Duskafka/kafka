package com.example.kafka.outbox;

import java.util.Map;

import com.example.kafka.common.Topics;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerConfig;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * PostgreSQL이 필요하므로 outbox 프로필을 켰을 때만 동작한다.
 */
@Configuration(proxyBeanMethods = false)
@EnableScheduling
@Profile("outbox")
public class OutboxConfig {

	static final String TEMPLATE = "outboxKafkaTemplate";

	/** 메시지마다 붙이는 고유 번호. 같은 메시지를 다시 보내면 번호도 같아서, 받는 쪽이 중복인지 알 수 있다. */
	static final String MESSAGE_ID = "message-id";

	@Bean
	NewTopic outboxOrdersTopic() {
		return TopicBuilder.name(Topics.OUTBOX_ORDERS).partitions(1).build();
	}

	/**
	 * 전송이 끝날 때까지 DB 트랜잭션을 열어 두므로, Kafka가 멈췄을 때 오래 기다리지 않도록 2분(기본값)을 5초로 줄였다.
	 * 재시도 횟수(retries)를 줄이지 않는 이유는 ReplicationConfig에 적었다.
	 */
	@Bean(name = TEMPLATE, defaultCandidate = false)
	KafkaTemplate<String, String> outboxKafkaTemplate(ProducerFactory<String, String> producerFactory) {
		return new KafkaTemplate<>(producerFactory,
				Map.of(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 3000, ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 5000,
						ProducerConfig.MAX_BLOCK_MS_CONFIG, 5000));
	}

}

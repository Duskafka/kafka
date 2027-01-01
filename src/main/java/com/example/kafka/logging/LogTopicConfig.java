package com.example.kafka.logging;

import com.example.kafka.common.Topics;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.config.TopicBuilder;

/**
 * 로그 토픽. 로그는 Elasticsearch에 저장되므로 Kafka에는 하루만 보관한다. Logstash가 멈춰도 하루 안에 다시 켜면 이어서 읽는다.
 */
@Configuration(proxyBeanMethods = false)
@Profile("elk")
public class LogTopicConfig {

	@Bean
	NewTopic logTopic() {
		return TopicBuilder.name(Topics.LOGS)
			.partitions(1)
			.replicas(1)
			.config(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(24 * 60 * 60 * 1000))
			.build();
	}

}

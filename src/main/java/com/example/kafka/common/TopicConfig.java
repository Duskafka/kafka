package com.example.kafka.common;

import java.util.stream.Stream;

import org.apache.kafka.clients.admin.NewTopic;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

/**
 * 애플리케이션이 시작할 때 KafkaAdmin이 아래 토픽을 만든다. 이미 있으면 그대로 둔다.
 */
@Configuration(proxyBeanMethods = false)
public class TopicConfig {

	@Bean
	KafkaAdmin.NewTopics singlePartitionTopics() {
		return new KafkaAdmin.NewTopics(Stream
			.of(Topics.BASIC, Topics.JSON, Topics.HEADER, Topics.BATCH, Topics.MANUAL_ACK, Topics.FILTER,
					Topics.BLOCKING_RETRY, Topics.BLOCKING_RETRY_DLT, Topics.NON_BLOCKING_RETRY, Topics.TX_ORDERS,
					Topics.TX_PAYMENTS, Topics.TX_PIPELINE_INPUT, Topics.TX_PIPELINE_OUTPUT, Topics.REQUEST,
					Topics.REPLY, Topics.SEEK, Topics.PAUSE, Topics.INTERCEPTOR, Topics.SHARE_GROUP,
					Topics.STREAMS_ORDERS, Topics.STREAMS_LARGE_ORDERS, Topics.STREAMS_SALES,
					Topics.REBALANCE_SLOW)
			.map((name) -> topic(name, 1))
			.toArray(NewTopic[]::new));
	}

	/** 키에 따라 메시지가 나뉘는 것을 보려면 파티션이 여러 개 필요하다. */
	@Bean
	NewTopic partitionTopic() {
		return topic(Topics.PARTITION, 3);
	}

	/** 앱을 2개나 3개 띄웠을 때 똑같이 나눌 수 있도록 6개로 만든다. */
	@Bean
	NewTopic rebalanceTopic() {
		return topic(Topics.REBALANCE, 6);
	}

	private static NewTopic topic(String name, int partitions) {
		// 복제본 수를 정하지 않으면 브로커의 기본값(default.replication.factor)을 따른다.
		// 브로커가 1대인 compose.yaml에서는 1, 3대인 compose.cluster.yaml에서는 3이다.
		return TopicBuilder.name(name).partitions(partitions).build();
	}

}

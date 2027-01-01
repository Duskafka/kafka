package com.example.kafka.sharegroup;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ShareKafkaListenerContainerFactory;
import org.springframework.kafka.core.DefaultShareConsumerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.ShareConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties.ShareAckMode;

/**
 * Share Group은 Spring Boot가 자동으로 설정해 주지 않으므로 팩토리를 직접 만든다.
 */
@Configuration(proxyBeanMethods = false)
public class ShareGroupConfig {

	static final String LISTENER_FACTORY = "shareListenerContainerFactory";

	static final String GROUP_ID = "share-group";

	private static final Logger log = LoggerFactory.getLogger(ShareGroupConfig.class);

	/**
	 * 접속 정보만 가져오고 나머지는 직접 지정한다. auto.offset.reset, isolation.level처럼 일반 컨슈머 그룹에만 쓰는 설정이
	 * 섞이면 Share 컨슈머가 만들어지지 않는다.
	 */
	@Bean
	ShareConsumerFactory<String, String> shareConsumerFactory(KafkaAdmin kafkaAdmin) {
		Map<String, Object> config = new HashMap<>(kafkaAdmin.getConfigurationProperties());
		config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
		config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
		// 한 컨슈머가 메시지를 독차지하지 않도록 한 번에 1개씩만 가져온다. 기본 모드(batch_optimized)에서는
		// max.poll.records를 넘겨서 묶음째 가져갈 수 있으므로, 개수를 정확히 지키는 record_limit으로 바꾼다.
		config.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1);
		config.put(ConsumerConfig.SHARE_ACQUIRE_MODE_CONFIG, "record_limit");
		return new DefaultShareConsumerFactory<>(config);
	}

	@Bean(name = LISTENER_FACTORY)
	ShareKafkaListenerContainerFactory<String, String> shareListenerContainerFactory(
			ShareConsumerFactory<String, String> shareConsumerFactory) {
		ShareKafkaListenerContainerFactory<String, String> factory = new ShareKafkaListenerContainerFactory<>(
				shareConsumerFactory);
		// MANUAL: 메시지마다 리스너가 직접 결과(acknowledge, release, reject)를 알린다.
		factory.getContainerProperties().setShareAckMode(ShareAckMode.MANUAL);
		return factory;
	}

	/**
	 * Share Group의 시작 위치는 컨슈머가 아니라 브로커에 저장되는 그룹 설정이고 기본값은 latest다. 그룹이 만들어지기 전에 보낸
	 * 메시지도 받을 수 있도록 리스너가 시작하기 전에 earliest로 바꾼다.
	 */
	@Bean
	SmartInitializingSingleton shareGroupOffsetReset(Admin admin) {
		return () -> {
			ConfigResource group = new ConfigResource(ConfigResource.Type.GROUP, GROUP_ID);
			AlterConfigOp earliest = new AlterConfigOp(new ConfigEntry("share.auto.offset.reset", "earliest"),
					AlterConfigOp.OpType.SET);
			try {
				admin.incrementalAlterConfigs(Map.of(group, List.of(earliest))).all().get();
			}
			catch (ExecutionException ex) {
				// Share Group을 지원하지 않는 브로커에서도 나머지 예제는 쓸 수 있도록 경고만 남긴다.
				log.warn("[share-group] 그룹 설정을 바꾸지 못했습니다. 그룹이 만들어진 뒤에 보낸 메시지만 받습니다.", ex);
			}
			catch (InterruptedException ex) {
				Thread.currentThread().interrupt();
			}
		};
	}

}

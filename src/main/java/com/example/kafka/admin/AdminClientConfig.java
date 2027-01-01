package com.example.kafka.admin;

import org.apache.kafka.clients.admin.Admin;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaAdmin;

@Configuration(proxyBeanMethods = false)
public class AdminClientConfig {

	/**
	 * KafkaAdmin은 토픽 생성과 조회 정도만 제공한다. 컨슈머 그룹 조회처럼 더 많은 기능이 필요하면 Kafka의 Admin 클라이언트를 직접
	 * 쓴다. 스레드에 안전하므로 하나를 만들어 계속 쓰고, 종료할 때 스프링이 close()를 호출한다.
	 */
	@Bean
	Admin kafkaAdminClient(KafkaAdmin kafkaAdmin) {
		return Admin.create(kafkaAdmin.getConfigurationProperties());
	}

}

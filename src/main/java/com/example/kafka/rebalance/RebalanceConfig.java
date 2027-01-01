package com.example.kafka.rebalance;

import org.springframework.boot.kafka.autoconfigure.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;

@Configuration(proxyBeanMethods = false)
public class RebalanceConfig {

	static final String LISTENER_FACTORY = "rebalanceListenerContainerFactory";

	/** 파티션을 받고 반납할 때마다 RebalanceLogger를 호출하는 컨테이너. */
	@Bean(name = LISTENER_FACTORY, defaultCandidate = false)
	ConcurrentKafkaListenerContainerFactory<Object, Object> rebalanceListenerContainerFactory(
			ConcurrentKafkaListenerContainerFactoryConfigurer configurer, ConsumerFactory<Object, Object> consumerFactory) {
		ConcurrentKafkaListenerContainerFactory<Object, Object> factory = new ConcurrentKafkaListenerContainerFactory<>();
		configurer.configure(factory, consumerFactory);
		factory.getContainerProperties().setConsumerRebalanceListener(new RebalanceLogger());
		return factory;
	}

}

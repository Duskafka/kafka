package com.example.kafka.metrics;

import java.util.Map;
import java.util.Objects;

import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;

/**
 * 리스너 처리 시간 지표(spring.kafka.listener)에 컨슈머 그룹 이름을 붙인다.
 * <p>
 * 지표 자체는 Actuator만 추가하면 자동으로 생긴다. 다만 리스너 이름이 "KafkaListenerEndpointContainer#3-0"처럼 나와서 어떤
 * 리스너인지 알기 어렵다.
 */
@Configuration(proxyBeanMethods = false)
public class ListenerMetricsConfig {

	/** 컨테이너 팩토리가 예제마다 따로 있으므로, 팩토리마다 설정하지 않고 여기서 한 번에 적용한다. */
	@Bean
	static BeanPostProcessor listenerGroupTag() {
		return new BeanPostProcessor() {
			@Override
			public Object postProcessAfterInitialization(Object bean, String beanName) {
				if (bean instanceof ConcurrentKafkaListenerContainerFactory<?, ?> factory) {
					factory.setContainerCustomizer((container) -> container.getContainerProperties()
						.setMicrometerTags(Map.of("group", Objects.requireNonNullElse(container.getGroupId(), "none"))));
				}
				return bean;
			}
		};
	}

}

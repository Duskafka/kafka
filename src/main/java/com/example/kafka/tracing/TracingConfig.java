package com.example.kafka.tracing;

import io.micrometer.tracing.exporter.SpanExportingPredicate;

import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.config.AbstractKafkaListenerContainerFactory;
import org.springframework.kafka.core.KafkaTemplate;

/**
 * 메시지를 보낼 때 추적 번호를 헤더(traceparent)에 넣고, 받을 때 꺼내서 이어 준다. 그래서 여러 토픽을 거쳐도 하나의 추적으로 보인다.
 */
@Configuration(proxyBeanMethods = false)
@Profile("tracing")
public class TracingConfig {

	/**
	 * {@code spring.kafka.template.observation-enabled} 설정은 자동으로 만들어진 KafkaTemplate에만 적용된다. 이 프로젝트는
	 * 예제마다 KafkaTemplate을 따로 만들었으므로 여기서 한 번에 켠다.
	 */
	@Bean
	static BeanPostProcessor kafkaTracing() {
		return new BeanPostProcessor() {
			@Override
			public Object postProcessAfterInitialization(Object bean, String beanName) {
				if (bean instanceof KafkaTemplate<?, ?> template) {
					template.setObservationEnabled(true);
					template.setObservationConvention(new TemplateMetricTags());
				}
				if (bean instanceof AbstractKafkaListenerContainerFactory<?, ?, ?> factory) {
					factory.getContainerProperties().setObservationEnabled(true);
					factory.getContainerProperties().setObservationConvention(new ListenerMetricTags());
					// 배치 리스너는 원래 묶음마다 한 번만 기록해서, 묶음의 첫 메시지 말고는 추적이 끊긴다. 메시지마다 기록하게 바꾼다.
					factory.getContainerProperties().setRecordObservationsInBatch(true);
				}
				return bean;
			}
		};
	}

	/** Prometheus가 5초마다 보내는 요청까지 기록하면 볼 것이 묻히므로 뺀다. */
	@Bean
	SpanExportingPredicate ignoreActuator() {
		return (span) -> span.getName() == null || !span.getName().contains("/actuator");
	}

}

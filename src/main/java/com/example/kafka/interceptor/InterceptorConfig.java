package com.example.kafka.interceptor;

import org.springframework.boot.kafka.autoconfigure.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;

/**
 * 인터셉터를 이 예제에만 적용하려고 직접 생성해서 넣는다. RecordInterceptor를 그냥 빈으로 등록하면 Spring Boot가 기본 리스너
 * 전체에 적용한다.
 */
@Configuration(proxyBeanMethods = false)
public class InterceptorConfig {

	static final String TEMPLATE = "interceptedKafkaTemplate";

	static final String LISTENER_FACTORY = "interceptedListenerContainerFactory";

	@Bean(name = TEMPLATE, defaultCandidate = false)
	KafkaTemplate<String, String> interceptedKafkaTemplate(ProducerFactory<String, String> producerFactory) {
		KafkaTemplate<String, String> template = new KafkaTemplate<>(producerFactory);
		template.setProducerInterceptor(new AuditProducerInterceptor());
		return template;
	}

	@Bean(name = LISTENER_FACTORY, defaultCandidate = false)
	ConcurrentKafkaListenerContainerFactory<Object, Object> interceptedListenerContainerFactory(
			ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
			ConsumerFactory<Object, Object> consumerFactory) {
		ConcurrentKafkaListenerContainerFactory<Object, Object> factory = new ConcurrentKafkaListenerContainerFactory<>();
		configurer.configure(factory, consumerFactory);
		factory.setRecordInterceptor(new TimingRecordInterceptor());
		return factory;
	}

}

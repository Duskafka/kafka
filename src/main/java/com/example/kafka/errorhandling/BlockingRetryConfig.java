package com.example.kafka.errorhandling;

import org.springframework.boot.kafka.autoconfigure.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration(proxyBeanMethods = false)
public class BlockingRetryConfig {

	static final String LISTENER_FACTORY = "blockingRetryListenerContainerFactory";

	/**
	 * 1초 간격으로 2번 재시도하고(총 3번 시도), 그래도 실패하면 DLT(Dead Letter Topic)로 보낸다.
	 * <p>
	 * 재시도하는 동안 같은 파티션의 다음 메시지는 기다린다. 순서는 지켜지지만 처리가 밀릴 수 있다.
	 */
	@Bean(name = LISTENER_FACTORY, defaultCandidate = false)
	ConcurrentKafkaListenerContainerFactory<Object, Object> blockingRetryListenerContainerFactory(
			ConcurrentKafkaListenerContainerFactoryConfigurer configurer, ConsumerFactory<Object, Object> consumerFactory,
			KafkaTemplate<Object, Object> kafkaTemplate) {
		DefaultErrorHandler errorHandler = new DefaultErrorHandler(new DeadLetterPublishingRecoverer(kafkaTemplate),
				new FixedBackOff(1000, 2));
		// 다시 해도 결과가 같은 오류(잘못된 입력 등)는 재시도 없이 바로 DLT로 보낸다.
		errorHandler.addNotRetryableExceptions(IllegalArgumentException.class);

		ConcurrentKafkaListenerContainerFactory<Object, Object> factory = new ConcurrentKafkaListenerContainerFactory<>();
		configurer.configure(factory, consumerFactory);
		factory.setCommonErrorHandler(errorHandler);
		return factory;
	}

}

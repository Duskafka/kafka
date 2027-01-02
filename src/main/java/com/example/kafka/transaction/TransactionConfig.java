package com.example.kafka.transaction;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.kafka.autoconfigure.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.transaction.KafkaTransactionManager;

/**
 * 트랜잭션 전용 프로듀서 설정.
 * <p>
 * spring.kafka.producer.transaction-id-prefix를 쓰면 더 간단하지만, 그러면 모든 KafkaTemplate이 트랜잭션 안에서만
 * 동작한다. 다른 예제에 영향을 주지 않도록 전용 빈으로 나눴다.
 */
@Configuration(proxyBeanMethods = false)
public class TransactionConfig {

	static final String TEMPLATE = "transactionalKafkaTemplate";

	static final String LISTENER_FACTORY = "transactionalListenerContainerFactory";

	private static final String PRODUCER_FACTORY = "transactionalProducerFactory";

	@Bean(name = PRODUCER_FACTORY, defaultCandidate = false)
	ProducerFactory<String, String> transactionalProducerFactory(ProducerFactory<String, String> producerFactory,
			@Value("${server.port:8080}") String port) {
		DefaultKafkaProducerFactory<String, String> factory = new DefaultKafkaProducerFactory<>(
				producerFactory.getConfigurationProperties());
		// 애플리케이션을 여러 대 띄웠을 때 이 값이 같으면 서로의 트랜잭션을 중단시킨다. 그래서 포트 번호로 구분한다.
		factory.setTransactionIdPrefix("example-tx-" + port + "-");
		return factory;
	}

	@Bean(name = TEMPLATE, defaultCandidate = false)
	KafkaTemplate<String, String> transactionalKafkaTemplate(
			@Qualifier(PRODUCER_FACTORY) ProducerFactory<String, String> producerFactory) {
		return new KafkaTemplate<>(producerFactory);
	}

	/**
	 * 리스너를 호출하기 전에 트랜잭션을 시작하는 컨테이너. 리스너가 정상 종료하면 보낸 메시지와 읽은 오프셋을 함께 커밋하고,
	 * 예외가 나면 둘 다 취소한 뒤 메시지를 다시 받는다.
	 */
	@Bean(name = LISTENER_FACTORY, defaultCandidate = false)
	ConcurrentKafkaListenerContainerFactory<Object, Object> transactionalListenerContainerFactory(
			ConcurrentKafkaListenerContainerFactoryConfigurer configurer, ConsumerFactory<Object, Object> consumerFactory,
			@Qualifier(PRODUCER_FACTORY) ProducerFactory<String, String> producerFactory) {
		ConcurrentKafkaListenerContainerFactory<Object, Object> factory = new ConcurrentKafkaListenerContainerFactory<>();
		configurer.configure(factory, consumerFactory);
		factory.getContainerProperties().setKafkaAwareTransactionManager(new KafkaTransactionManager<>(producerFactory));
		return factory;
	}

}

package com.example.kafka.common;

import java.util.HashMap;
import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.kafka.autoconfigure.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;

/**
 * 객체를 JSON으로 주고받는 예제들이 함께 쓰는 설정.
 * <p>
 * {@code defaultCandidate = false}로 등록하는 이유: 그냥 등록하면 Spring Boot가 "KafkaTemplate이 이미 있다"고
 * 판단해 기본(문자열) KafkaTemplate을 만들지 않는다. 대신 주입받을 때 {@code @Qualifier}로 이름을 지정해야 한다.
 */
@Configuration(proxyBeanMethods = false)
public class JsonKafkaConfig {

	public static final String TEMPLATE = "jsonKafkaTemplate";

	public static final String LISTENER_FACTORY = "jsonListenerContainerFactory";

	/** application.yaml의 설정을 그대로 쓰되, 값 직렬화 방식만 JSON으로 바꾼다. */
	@Bean(name = TEMPLATE, defaultCandidate = false)
	KafkaTemplate<String, Object> jsonKafkaTemplate(ProducerFactory<String, Object> producerFactory) {
		return new KafkaTemplate<>(producerFactory,
				Map.of(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JacksonJsonSerializer.class));
	}

	@Bean(name = LISTENER_FACTORY, defaultCandidate = false)
	ConcurrentKafkaListenerContainerFactory<?, ?> jsonListenerContainerFactory(
			ConcurrentKafkaListenerContainerFactoryConfigurer configurer, ConsumerFactory<Object, Object> consumerFactory,
			@Qualifier(TEMPLATE) KafkaTemplate<String, Object> jsonKafkaTemplate) {
		Map<String, Object> config = new HashMap<>(consumerFactory.getConfigurationProperties());
		// 역직렬화는 리스너가 호출되기 전에 일어난다. ErrorHandlingDeserializer로 감싸지 않으면
		// 깨진 메시지 하나 때문에 컨슈머가 같은 위치에서 무한히 실패한다.
		config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
		config.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, JacksonJsonDeserializer.class);
		// 어떤 클래스로 바꿀지는 프로듀서가 넣은 __TypeId__ 헤더로 결정한다.
		// 아무 클래스나 만들지 못하도록 신뢰할 패키지를 제한한다.
		config.put(JacksonJsonDeserializer.TRUSTED_PACKAGES, "com.example.kafka.*");

		ConcurrentKafkaListenerContainerFactory<Object, Object> factory = new ConcurrentKafkaListenerContainerFactory<>();
		configurer.configure(factory, new DefaultKafkaConsumerFactory<>(config));
		factory.setReplyTemplate(jsonKafkaTemplate); // @SendTo 응답도 JSON으로 보낸다
		return factory;
	}

}

package com.example.kafka.avro;

import java.util.HashMap;
import java.util.Map;

import com.example.kafka.common.Topics;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.avro.util.ClassSecurityValidator;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.kafka.autoconfigure.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;

/**
 * Schema Registry가 필요하므로 avro 프로필을 켰을 때만 동작한다.
 */
@Configuration(proxyBeanMethods = false)
@Profile("avro")
public class AvroConfig {

	static final String TEMPLATE = "avroKafkaTemplate";

	static final String LISTENER_FACTORY = "avroListenerContainerFactory";

	private final String schemaRegistryUrl;

	AvroConfig(@Value("${example.schema-registry-url}") String schemaRegistryUrl) {
		this.schemaRegistryUrl = schemaRegistryUrl;
		// Avro는 스키마에 적힌 이름으로 클래스를 만들기 때문에, 신뢰하는 클래스만 허용한다.
		// 여기에 등록하지 않으면 "Forbidden ... This class is not trusted" 오류가 난다.
		ClassSecurityValidator.setGlobal(ClassSecurityValidator.composite(ClassSecurityValidator.DEFAULT,
				ClassSecurityValidator.builder().add(OrderCreated.class).build()));
	}

	@Bean
	NewTopic avroTopic() {
		return TopicBuilder.name(Topics.AVRO).partitions(1).replicas(1).build();
	}

	/**
	 * 처음 보낼 때 스키마를 Schema Registry에 등록하고, 메시지에는 스키마 전체가 아니라 ID만 넣는다. 그래서 JSON보다 메시지가 작고,
	 * 호환되지 않는 스키마는 보내는 시점에 막힌다.
	 */
	@Bean(name = TEMPLATE, defaultCandidate = false)
	KafkaTemplate<String, OrderCreated> avroKafkaTemplate(ProducerFactory<String, OrderCreated> producerFactory) {
		return new KafkaTemplate<>(producerFactory,
				Map.of(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class,
						KafkaAvroDeserializerConfig.SCHEMA_REGISTRY_URL_CONFIG, this.schemaRegistryUrl));
	}

	@Bean(name = LISTENER_FACTORY, defaultCandidate = false)
	ConcurrentKafkaListenerContainerFactory<Object, Object> avroListenerContainerFactory(
			ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
			ConsumerFactory<Object, Object> consumerFactory) {
		Map<String, Object> config = new HashMap<>(consumerFactory.getConfigurationProperties());
		config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
		config.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, KafkaAvroDeserializer.class);
		config.put(KafkaAvroDeserializerConfig.SCHEMA_REGISTRY_URL_CONFIG, this.schemaRegistryUrl);
		// true: 생성된 OrderCreated 클래스로 변환한다. false면 범용 타입인 GenericRecord로 받는다.
		config.put(KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, true);

		ConcurrentKafkaListenerContainerFactory<Object, Object> factory = new ConcurrentKafkaListenerContainerFactory<>();
		configurer.configure(factory, new DefaultKafkaConsumerFactory<>(config));
		return factory;
	}

}

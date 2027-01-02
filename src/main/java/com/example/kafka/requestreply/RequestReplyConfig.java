package com.example.kafka.requestreply;

import java.util.Map;

import com.example.kafka.common.JsonKafkaConfig;
import com.example.kafka.common.OrderEvent;
import com.example.kafka.common.Topics;
import org.apache.kafka.clients.producer.ProducerConfig;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.requestreply.ReplyingKafkaTemplate;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;

@Configuration(proxyBeanMethods = false)
public class RequestReplyConfig {

	static final String TEMPLATE = "paymentReplyingKafkaTemplate";

	private static final String PRODUCER_FACTORY = "paymentProducerFactory";

	private static final String REPLY_GROUP_PREFIX = "request-reply-client-group-";

	/**
	 * 값을 JSON으로 보내는 전용 팩토리. ReplyingKafkaTemplate은 팩토리를 닫아 주지 않으므로, 종료할 때 스프링이 프로듀서를 닫도록
	 * 빈으로 등록한다.
	 */
	@Bean(name = PRODUCER_FACTORY, defaultCandidate = false)
	ProducerFactory<String, OrderEvent> paymentProducerFactory(ProducerFactory<String, OrderEvent> producerFactory) {
		return producerFactory.copyWithConfigurationOverride(
				Map.of(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JacksonJsonSerializer.class));
	}

	/**
	 * 요청마다 상관관계 ID를 헤더에 넣어 보내고, 응답 토픽에서 ID가 같은 메시지를 찾아 돌려주는 템플릿.
	 * <p>
	 * 응답 그룹은 포트 번호를 붙여 인스턴스마다 다르게 한다. 같으면 응답이 다른 인스턴스로 가서, 기다리던 쪽은 시간 초과로 실패한다.
	 */
	@Bean(name = TEMPLATE, defaultCandidate = false)
	ReplyingKafkaTemplate<String, OrderEvent, PaymentResult> paymentReplyingKafkaTemplate(
			@Qualifier(PRODUCER_FACTORY) ProducerFactory<String, OrderEvent> producerFactory,
			@Qualifier(JsonKafkaConfig.LISTENER_FACTORY) ConcurrentKafkaListenerContainerFactory<String, PaymentResult> listenerFactory,
			@Value("${server.port:8080}") String port) {
		String replyGroup = REPLY_GROUP_PREFIX + port;
		ConcurrentMessageListenerContainer<String, PaymentResult> replyContainer = listenerFactory
			.createContainer(Topics.REPLY);
		replyContainer.getContainerProperties().setGroupId(replyGroup);
		// 직접 만든 컨테이너는 그룹이 나중에 정해지므로, 지표에 붙일 그룹 이름도 여기서 지정한다. (ListenerMetricsConfig 참고)
		replyContainer.getContainerProperties().setMicrometerTags(Map.of("group", replyGroup));
		// 추적을 켜면 응답 하나를 컨테이너와 템플릿이 각각 기록해서 두 번 센다. 템플릿의 기록만 남긴다.
		if (replyContainer.getContainerProperties().isObservationEnabled()) {
			replyContainer.getContainerProperties().setObservationEnabled(false);
			replyContainer.getContainerProperties().setMicrometerEnabled(false);
		}
		ReplyingKafkaTemplate<String, OrderEvent, PaymentResult> template = new ReplyingKafkaTemplate<>(producerFactory,
				replyContainer);
		// 모든 인스턴스가 같은 응답 토픽을 읽으므로 남의 응답도 보인다. 이 설정이 없으면 그때마다 ERROR 로그가 남는다.
		template.setSharedReplyTopic(true);
		return template;
	}

}

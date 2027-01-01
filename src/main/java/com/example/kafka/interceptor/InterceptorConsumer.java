package com.example.kafka.interceptor;

import com.example.kafka.common.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

@Component
public class InterceptorConsumer {

	private static final Logger log = LoggerFactory.getLogger(InterceptorConsumer.class);

	@KafkaListener(topics = Topics.INTERCEPTOR, groupId = "interceptor-group",
			containerFactory = InterceptorConfig.LISTENER_FACTORY)
	void listen(String message, @Header(AuditProducerInterceptor.SENDER) String sender) {
		log.info("[interceptor] 수신: {} (인터셉터가 넣은 sender={})", message, sender);
	}

}

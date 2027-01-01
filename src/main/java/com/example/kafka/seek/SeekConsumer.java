package com.example.kafka.seek;

import com.example.kafka.common.Topics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.AbstractConsumerSeekAware;
import org.springframework.stereotype.Component;

/**
 * Kafka는 소비한 메시지를 지우지 않으므로 오프셋을 되돌려 다시 읽을 수 있다.
 * <p>
 * AbstractConsumerSeekAware를 상속하면 {@code seekToBeginning()}, {@code seekToEnd()},
 * {@code seekToTimestamp(long)}을 어느 스레드에서든 호출할 수 있다. 실제 이동은 다음 poll 직전에 일어난다.
 */
@Component
public class SeekConsumer extends AbstractConsumerSeekAware {

	private static final Logger log = LoggerFactory.getLogger(SeekConsumer.class);

	@KafkaListener(topics = Topics.SEEK, groupId = "seek-group")
	void listen(ConsumerRecord<String, String> record) {
		log.info("[seek] 수신: {} (offset={})", record.value(), record.offset());
	}

}

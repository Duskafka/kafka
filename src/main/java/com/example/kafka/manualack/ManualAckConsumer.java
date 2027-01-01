package com.example.kafka.manualack;

import java.time.Duration;
import java.util.HashSet;
import java.util.Set;

import com.example.kafka.common.Topics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

@Component
public class ManualAckConsumer {

	private static final Logger log = LoggerFactory.getLogger(ManualAckConsumer.class);

	private final Set<Long> nackedOffsets = new HashSet<>();

	/**
	 * 기본값(BATCH)에서는 poll한 메시지를 모두 처리하면 스프링이 알아서 커밋한다. MANUAL에서는 acknowledge()를 호출한
	 * 메시지만 커밋된다. 커밋하지 않고 종료하면 다음에 시작할 때 그 메시지부터 다시 받는다.
	 */
	@KafkaListener(topics = Topics.MANUAL_ACK, groupId = "manual-ack-group", ackMode = "MANUAL")
	void listen(ConsumerRecord<String, String> record, Acknowledgment ack) {
		if (record.value().contains("retry") && this.nackedOffsets.add(record.offset())) {
			log.warn("[manual-ack] nack, 1초 뒤 다시 받음: {} (offset={})", record.value(), record.offset());
			ack.nack(Duration.ofSeconds(1));
			return;
		}
		log.info("[manual-ack] 처리 완료 후 커밋: {} (offset={})", record.value(), record.offset());
		ack.acknowledge();
	}

}

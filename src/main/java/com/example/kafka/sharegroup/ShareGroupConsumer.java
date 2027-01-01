package com.example.kafka.sharegroup;

import com.example.kafka.common.Topics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.ShareAcknowledgment;
import org.springframework.stereotype.Component;

/**
 * Kafka를 메시지 큐처럼 쓰는 Share Group(KIP-932) 예제.
 * <p>
 * 일반 컨슈머 그룹은 파티션 단위로 일을 나누므로 컨슈머를 파티션 수보다 늘려도 소용없다. Share Group은 메시지 단위로 나누기 때문에
 * 파티션이 1개여도 여러 컨슈머가 함께 처리한다. 대신 처리 순서는 보장되지 않는다.
 */
@Component
public class ShareGroupConsumer {

	private static final Logger log = LoggerFactory.getLogger(ShareGroupConsumer.class);

	/** 파티션 1개짜리 토픽을 컨슈머 3개가 함께 읽는다. */
	@KafkaListener(id = "share", topics = Topics.SHARE_GROUP, groupId = ShareGroupConfig.GROUP_ID, concurrency = "3",
			containerFactory = ShareGroupConfig.LISTENER_FACTORY)
	void listen(ConsumerRecord<String, String> record, ShareAcknowledgment ack) throws InterruptedException {
		String message = record.value();
		int deliveryCount = record.deliveryCount().map(Short::intValue).orElse(1);
		Thread.sleep(50); // 메시지가 여러 컨슈머로 나뉘는 것이 보이도록 처리 시간을 흉내 낸다

		if (message.contains("reject")) {
			log.warn("[share-group] reject, 다시 받지 않음: {}", message);
			ack.reject();
		}
		else if (message.contains("release") && deliveryCount == 1) {
			log.warn("[share-group] release, 다른 컨슈머가 다시 받음: {} (전달 횟수={})", message, deliveryCount);
			ack.release();
		}
		else {
			log.info("[share-group] 처리 완료: {} (전달 횟수={}, thread={})", message, deliveryCount,
					Thread.currentThread().getName());
			ack.acknowledge();
		}
	}

}

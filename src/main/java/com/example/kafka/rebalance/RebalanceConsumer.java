package com.example.kafka.rebalance;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import com.example.kafka.common.Topics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * 앱을 여러 개 띄우고 끄면서 파티션 담당이 바뀌는 것을 본다.
 * <p>
 * {@code clientIdPrefix}에 포트 번호를 넣어서, 어느 앱이 어떤 파티션을 맡았는지 조회할 때 구분한다.
 */
@Component
public class RebalanceConsumer {

	static final String CLASSIC_GROUP = "rebalance-classic-group";

	static final String CONSUMER_GROUP = "rebalance-consumer-group";

	static final String SLOW_GROUP = "rebalance-slow-group";

	private static final Logger log = LoggerFactory.getLogger(RebalanceConsumer.class);

	private final Set<Long> slowOffsets = ConcurrentHashMap.newKeySet();

	/** 기존 방식(기본값). 누가 들어오거나 나가면 모두가 파티션을 전부 반납하고 다시 나눠 받는다. 그동안 그룹 전체가 멈춘다. */
	@KafkaListener(topics = Topics.REBALANCE, groupId = CLASSIC_GROUP, clientIdPrefix = "app-${server.port:8080}-classic",
			containerFactory = RebalanceConfig.LISTENER_FACTORY, properties = "group.protocol=classic")
	void classic(ConsumerRecord<String, String> record) {
		log.info("[rebalance] {} 처리: {} (partition={})", CLASSIC_GROUP, record.value(), record.partition());
	}

	/** 새 방식(KIP-848). 브로커가 담당을 정하고, 옮겨야 하는 파티션만 반납한다. 나머지는 멈추지 않는다. */
	@KafkaListener(topics = Topics.REBALANCE, groupId = CONSUMER_GROUP, clientIdPrefix = "app-${server.port:8080}-consumer",
			containerFactory = RebalanceConfig.LISTENER_FACTORY, properties = "group.protocol=consumer")
	void consumer(ConsumerRecord<String, String> record) {
		log.info("[rebalance] {} 처리: {} (partition={})", CONSUMER_GROUP, record.value(), record.partition());
	}

	/**
	 * 처리가 max.poll.interval.ms(기본값 5분, 여기서는 5초)보다 오래 걸리면 멈춘 것으로 보고 그룹에서 내보낸다. 처리한 위치를
	 * 커밋하지 못하므로 같은 메시지를 다음 담당자가 다시 처리한다.
	 * <p>
	 * 실제로 처리가 계속 느리면 이 과정이 끝없이 반복된다. 여기서는 같은 메시지를 앱마다 처음 받을 때만 느리게 해서 끝나게 했다.
	 */
	@KafkaListener(topics = Topics.REBALANCE_SLOW, groupId = SLOW_GROUP, clientIdPrefix = "app-${server.port:8080}-slow",
			containerFactory = RebalanceConfig.LISTENER_FACTORY, properties = "max.poll.interval.ms=5000")
	void slow(ConsumerRecord<String, String> record) throws InterruptedException {
		if (this.slowOffsets.add(record.offset())) {
			log.info("[rebalance] {} 처리 시작, 8초 걸림: {} (offset={})", SLOW_GROUP, record.value(), record.offset());
			Thread.sleep(8000);
		}
		log.info("[rebalance] {} 처리 끝: {} (offset={})", SLOW_GROUP, record.value(), record.offset());
	}

}

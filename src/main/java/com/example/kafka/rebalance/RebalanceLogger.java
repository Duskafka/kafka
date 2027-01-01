package com.example.kafka.rebalance;

import java.util.Collection;
import java.util.List;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.kafka.listener.ConsumerAwareRebalanceListener;

/**
 * 파티션 담당이 바뀌는 과정을 로그로 남긴다.
 */
class RebalanceLogger implements ConsumerAwareRebalanceListener {

	private static final Logger log = LoggerFactory.getLogger(RebalanceLogger.class);

	/** 처리한 위치를 커밋한 뒤 호출된다. 메모리에 모아 둔 것이 있다면 여기서 저장해야 다음 담당자가 이어서 처리할 수 있다. */
	@Override
	public void onPartitionsRevokedAfterCommit(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
		log.info("[rebalance] {} 반납: {}", group(consumer), numbers(partitions));
	}

	/**
	 * 반납할 기회도 없이 빼앗겼다. 이미 다른 컨슈머가 맡았을 수 있으므로 커밋하거나 저장하면 안 된다.
	 * <p>
	 * spring-kafka는 이어서 위의 반납 메서드도 부른다. 거기서 무언가를 저장한다면 빼앗긴 경우인지 먼저 구분해야 한다.
	 */
	@Override
	public void onPartitionsLost(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
		log.warn("[rebalance] {} 빼앗김: {}", group(consumer), numbers(partitions));
	}

	@Override
	public void onPartitionsAssigned(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
		log.info("[rebalance] {} 새로 받음: {}, 현재 담당: {}", group(consumer), numbers(partitions),
				numbers(consumer.assignment()));
	}

	private static String group(Consumer<?, ?> consumer) {
		return consumer.groupMetadata().groupId();
	}

	private static List<Integer> numbers(Collection<TopicPartition> partitions) {
		return partitions.stream().map(TopicPartition::partition).sorted().toList();
	}

}

package com.example.kafka.batch;

import java.util.List;

import com.example.kafka.common.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class BatchConsumer {

	private static final Logger log = LoggerFactory.getLogger(BatchConsumer.class);

	/**
	 * 한 번의 poll로 가져온 메시지를 목록으로 받는다. DB에 한꺼번에 저장하는 경우처럼 묶어서 처리하는 편이 빠를 때 쓴다.
	 * <ul>
	 * <li>max.poll.records: 한 번에 받을 최대 개수</li>
	 * <li>fetch.min.bytes, fetch.max.wait.ms: 데이터가 이만큼 쌓이거나 시간이 지날 때까지 브로커가 응답을 미룬다.</li>
	 * </ul>
	 */
	@KafkaListener(topics = Topics.BATCH, groupId = "batch-group", batch = "true",
			properties = { "max.poll.records=5", "fetch.min.bytes=10000", "fetch.max.wait.ms=1000" })
	void listen(List<String> messages) {
		log.info("[batch] {}건 수신: {}", messages.size(), messages);
	}

}

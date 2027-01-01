package com.example.kafka.transaction;

import com.example.kafka.common.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class TransactionConsumer {

	private static final Logger log = LoggerFactory.getLogger(TransactionConsumer.class);

	/** 커밋된 메시지만 읽는다. */
	@KafkaListener(topics = { Topics.TX_ORDERS, Topics.TX_PAYMENTS }, groupId = "tx-committed-group",
			properties = "isolation.level=read_committed")
	void readCommitted(String message) {
		log.info("[transaction] read_committed 수신: {}", message);
	}

	/** 기본값인 read_uncommitted는 취소된 메시지까지 읽는다. 차이를 비교하려고 둔 리스너다. */
	@KafkaListener(topics = { Topics.TX_ORDERS, Topics.TX_PAYMENTS }, groupId = "tx-uncommitted-group",
			properties = "isolation.level=read_uncommitted")
	void readUncommitted(String message) {
		log.info("[transaction] read_uncommitted 수신: {}", message);
	}

}

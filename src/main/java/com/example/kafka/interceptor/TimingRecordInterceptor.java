package com.example.kafka.interceptor;

import java.time.Duration;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.kafka.listener.RecordInterceptor;

/**
 * 받는 쪽 인터셉터. 리스너 호출 전후에 실행되며 처리 시간 측정이나 MDC 설정 등에 쓴다.
 */
public class TimingRecordInterceptor implements RecordInterceptor<Object, Object> {

	private static final Logger log = LoggerFactory.getLogger(TimingRecordInterceptor.class);

	private final ThreadLocal<Long> startedAt = new ThreadLocal<>();

	/** null을 반환하면 리스너를 호출하지 않고 메시지를 건너뛴다. */
	@Override
	public ConsumerRecord<Object, Object> intercept(ConsumerRecord<Object, Object> record,
			Consumer<Object, Object> consumer) {
		this.startedAt.set(System.nanoTime());
		log.info("[interceptor] 리스너 호출 전: {}", record.value());
		return record;
	}

	/** 성공과 실패에 관계없이 마지막에 호출된다. 나눠 처리하려면 success(), failure()를 구현한다. */
	@Override
	public void afterRecord(ConsumerRecord<Object, Object> record, Consumer<Object, Object> consumer) {
		Duration elapsed = Duration.ofNanos(System.nanoTime() - this.startedAt.get());
		this.startedAt.remove();
		log.info("[interceptor] 리스너 호출 후: {} ({}ms)", record.value(), elapsed.toMillis());
	}

}

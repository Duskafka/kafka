package com.example.kafka.common;

/**
 * 예제에서 쓰는 토픽 이름. 예제끼리 섞이지 않도록 기능마다 토픽을 나눈다.
 */
public final class Topics {

	public static final String BASIC = "example.basic";

	public static final String JSON = "example.json";

	public static final String PARTITION = "example.partition";

	public static final String HEADER = "example.header";

	public static final String BATCH = "example.batch";

	public static final String MANUAL_ACK = "example.manual-ack";

	public static final String FILTER = "example.filter";

	public static final String BLOCKING_RETRY = "example.blocking-retry";

	/** DeadLetterPublishingRecoverer의 기본 규칙: 원본 토픽 이름 + "-dlt" */
	public static final String BLOCKING_RETRY_DLT = BLOCKING_RETRY + "-dlt";

	/** 재시도 토픽과 DLT는 @RetryableTopic이 자동으로 만든다. */
	public static final String NON_BLOCKING_RETRY = "example.non-blocking-retry";

	public static final String TX_ORDERS = "example.tx.orders";

	public static final String TX_PAYMENTS = "example.tx.payments";

	public static final String TX_PIPELINE_INPUT = "example.tx.pipeline-input";

	public static final String TX_PIPELINE_OUTPUT = "example.tx.pipeline-output";

	public static final String REQUEST = "example.request";

	public static final String REPLY = "example.reply";

	public static final String SEEK = "example.seek";

	public static final String PAUSE = "example.pause";

	public static final String INTERCEPTOR = "example.interceptor";

	public static final String SHARE_GROUP = "example.share-group";

	public static final String STREAMS_ORDERS = "example.streams.orders";

	public static final String STREAMS_LARGE_ORDERS = "example.streams.large-orders";

	public static final String STREAMS_SALES = "example.streams.sales";

	public static final String AVRO = "example.avro";

	public static final String REPLICATION = "example.replication";

	public static final String OUTBOX_ORDERS = "example.outbox.orders";

	public static final String REBALANCE = "example.rebalance";

	public static final String REBALANCE_SLOW = "example.rebalance.slow";

	/** 애플리케이션 로그. 이 이름을 logback-elk.xml과 docker/logstash/pipeline.conf에서도 쓴다. */
	public static final String LOGS = "example.logs";

	private Topics() {
	}

}

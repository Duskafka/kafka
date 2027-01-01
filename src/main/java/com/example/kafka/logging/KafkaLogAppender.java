package com.example.kafka.logging;

import java.time.Duration;
import java.util.Map;

import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import ch.qos.logback.core.encoder.Encoder;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.serialization.ByteArraySerializer;

/**
 * 로그를 Kafka 토픽으로 보내는 Logback appender. logback-elk.xml에서 사용한다.
 * <p>
 * 로그는 스프링보다 먼저 준비되므로 KafkaTemplate 대신 Kafka 클라이언트를 직접 쓴다. 로그 전송이 실패해도 애플리케이션 동작에는
 * 영향을 주지 않는다.
 */
public class KafkaLogAppender extends AppenderBase<ILoggingEvent> {

	private static final String CLIENT_ID = "log-appender";

	private static final String SEND_FAILED = "로그를 Kafka로 보내지 못했습니다";

	private String bootstrapServers;

	private String topic;

	private Encoder<ILoggingEvent> encoder;

	private Producer<byte[], byte[]> producer;

	@Override
	protected void append(ILoggingEvent event) {
		// 로그를 보내는 프로듀서가 남긴 로그까지 보내면, 장애가 났을 때 로그가 로그를 만드는 일이 끝없이 반복된다.
		if (event.getThreadName().endsWith("| " + CLIENT_ID)) {
			return;
		}
		if (this.producer == null) {
			this.producer = createProducer();
		}
		try {
			this.producer.send(new ProducerRecord<>(this.topic, this.encoder.encode(event)), (metadata, ex) -> {
				if (ex != null) {
					addWarn(SEND_FAILED, ex);
				}
			});
		}
		catch (KafkaException ex) {
			// 토픽을 기다리는 중에 애플리케이션이 종료되면 여기로 온다.
			addWarn(SEND_FAILED, ex);
		}
	}

	private Producer<byte[], byte[]> createProducer() {
		return new KafkaProducer<>(Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, this.bootstrapServers,
				ProducerConfig.CLIENT_ID_CONFIG, CLIENT_ID,
				// 로그는 조금 늦어도 되므로 0.1초 동안 모은 뒤 압축해서 보낸다.
				ProducerConfig.LINGER_MS_CONFIG, 100, ProducerConfig.COMPRESSION_TYPE_CONFIG, "gzip",
				// 처음 실행할 때는 토픽이 만들어질 때까지 기다린다.
				ProducerConfig.MAX_BLOCK_MS_CONFIG, 30_000), new ByteArraySerializer(), new ByteArraySerializer());
	}

	@Override
	public void stop() {
		super.stop();
		if (this.producer != null) {
			Thread.interrupted(); // AsyncAppender가 종료하면서 남긴 중단 표시를 지워야 남은 로그를 마저 보낼 수 있다
			this.producer.close(Duration.ofSeconds(2));
		}
	}

	public void setBootstrapServers(String bootstrapServers) {
		this.bootstrapServers = bootstrapServers;
	}

	public void setTopic(String topic) {
		this.topic = topic;
	}

	public void setEncoder(Encoder<ILoggingEvent> encoder) {
		this.encoder = encoder;
	}

}

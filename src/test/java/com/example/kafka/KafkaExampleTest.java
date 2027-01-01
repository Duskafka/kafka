package com.example.kafka;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

import org.junit.jupiter.api.extension.ExtendWith;

import org.springframework.boot.micrometer.metrics.test.autoconfigure.AutoConfigureMetrics;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.kafka.test.context.EmbeddedKafka;

/**
 * 모든 예제 테스트의 공통 설정.
 * <p>
 * 테스트용 내장 브로커를 띄우므로 Docker가 필요 없다. 설정이 같은 테스트끼리는 스프링 컨텍스트와 브로커를 함께 쓴다.
 * 소비 결과는 사용자가 보는 것과 똑같이 로그(OutputCapture)로 확인한다.
 */
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
@SpringBootTest(properties = {
		// 이전 실행의 상태가 남지 않도록 Streams 상태 저장소를 매번 새 디렉터리에 둔다.
		"spring.kafka.streams.state-dir=${java.io.tmpdir}/kafka-examples-test/${random.uuid}" })
@AutoConfigureMockMvc
@AutoConfigureMetrics // 테스트에서는 지표 내보내기가 기본으로 꺼져 있다
@EmbeddedKafka(partitions = 1, brokerProperties = { "auto.create.topics.enable=false",
		"share.coordinator.state.topic.replication.factor=1", "share.coordinator.state.topic.min.isr=1" })
@ExtendWith(OutputCaptureExtension.class)
public @interface KafkaExampleTest {

}

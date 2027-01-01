package com.example.kafka.avro;

import com.example.kafka.KafkaExampleTest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.assertj.MockMvcTester;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * mock:// 주소를 쓰면 Schema Registry 서버 없이 메모리에서 동작한다.
 */
@KafkaExampleTest
@ActiveProfiles("avro")
@TestPropertySource(properties = "example.schema-registry-url=mock://avro-tests")
class AvroTests {

	@Autowired
	private MockMvcTester mvc;

	@Test
	@DisplayName("Avro로 직렬화한 메시지를 생성된 클래스로 받는다")
	void sendAndReceive(CapturedOutput output) {
		assertThat(this.mvc.post()
			.uri("/api/avro")
			.param("orderId", "avro-1")
			.param("product", "keyboard")
			.param("amount", "50000")).hasStatus2xxSuccessful();

		await().untilAsserted(
				() -> assertThat(output).contains("[avro] 수신: orderId=avro-1, product=keyboard, amount=50000"));
	}

}

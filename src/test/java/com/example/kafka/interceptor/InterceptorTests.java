package com.example.kafka.interceptor;

import com.example.kafka.KafkaExampleTest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.test.web.servlet.assertj.MockMvcTester;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@KafkaExampleTest
class InterceptorTests {

	@Autowired
	private MockMvcTester mvc;

	@Test
	@DisplayName("보내기 전과 리스너 호출 전후에 인터셉터가 실행된다")
	void interceptSendAndReceive(CapturedOutput output) {
		assertThat(this.mvc.post().uri("/api/interceptor").param("message", "hello-interceptor"))
			.hasStatus2xxSuccessful();

		await().untilAsserted(() -> assertThat(output).contains("[interceptor] 브로커 응답: 저장됨")
			.containsSubsequence("[interceptor] 전송 직전: hello-interceptor",
					"[interceptor] 리스너 호출 전: hello-interceptor",
					"[interceptor] 수신: hello-interceptor (인터셉터가 넣은 sender=kafka-examples)",
					"[interceptor] 리스너 호출 후: hello-interceptor"));
	}

}

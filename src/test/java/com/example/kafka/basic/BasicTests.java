package com.example.kafka.basic;

import com.example.kafka.KafkaExampleTest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.http.HttpStatus;
import org.springframework.test.web.servlet.assertj.MockMvcTester;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@KafkaExampleTest
class BasicTests {

	@Autowired
	private MockMvcTester mvc;

	@Test
	@DisplayName("문자열 메시지를 보내고 받는다")
	void sendAndReceive(CapturedOutput output) {
		assertThat(this.mvc.post().uri("/api/basic").param("message", "hello-basic")).hasStatus(HttpStatus.ACCEPTED);

		await().untilAsserted(() -> assertThat(output).contains("[basic] 전송 성공: hello-basic")
			.contains("[basic] 수신: hello-basic"));
	}

}

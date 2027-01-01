package com.example.kafka.header;

import com.example.kafka.KafkaExampleTest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.test.web.servlet.assertj.MockMvcTester;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@KafkaExampleTest
class HeaderTests {

	@Autowired
	private MockMvcTester mvc;

	@Test
	@DisplayName("직접 넣은 헤더와 메타데이터를 함께 받는다")
	void readHeaders(CapturedOutput output) {
		assertThat(this.mvc.post().uri("/api/header").param("message", "hello-header").param("traceId", "trace-123"))
			.hasStatus2xxSuccessful();

		await().untilAsserted(() -> assertThat(output)
			.contains("[header] 수신: hello-header (traceId=trace-123, key=header-key, partition=0"));
	}

}

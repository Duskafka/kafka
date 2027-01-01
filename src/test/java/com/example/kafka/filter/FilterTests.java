package com.example.kafka.filter;

import com.example.kafka.KafkaExampleTest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.test.web.servlet.assertj.MockMvcTester;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@KafkaExampleTest
class FilterTests {

	@Autowired
	private MockMvcTester mvc;

	@Test
	@DisplayName("조건에 맞는 메시지만 리스너에 도착한다")
	void filterMessages(CapturedOutput output) {
		assertThat(this.mvc.post().uri("/api/filter").param("message", "normal")).hasStatus2xxSuccessful();
		assertThat(this.mvc.post().uri("/api/filter").param("message", "IMPORTANT-1")).hasStatus2xxSuccessful();

		await().untilAsserted(() -> assertThat(output).contains("[filter] 제외: normal")
			.contains("[filter] 수신: IMPORTANT-1"));
		assertThat(output).doesNotContain("[filter] 수신: normal");
	}

}

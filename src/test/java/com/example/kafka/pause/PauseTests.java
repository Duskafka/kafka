package com.example.kafka.pause;

import java.time.Duration;

import com.example.kafka.KafkaExampleTest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.test.web.servlet.assertj.MockMvcTester;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@KafkaExampleTest
class PauseTests {

	@Autowired
	private MockMvcTester mvc;

	@Test
	@DisplayName("일시정지 중에는 메시지를 받지 않고, 재개하면 이어서 받는다")
	void pauseAndResume(CapturedOutput output) {
		assertThat(this.mvc.post().uri("/api/listener/pause")).hasStatusOk();
		await().untilAsserted(() -> assertThat(this.mvc.get().uri("/api/listener/status")).bodyJson()
			.extractingPath("$.paused")
			.isEqualTo(true));

		assertThat(this.mvc.post().uri("/api/listener/messages").param("message", "while-paused")).hasStatus2xxSuccessful();
		await().during(Duration.ofSeconds(2))
			.atMost(Duration.ofSeconds(4))
			.untilAsserted(() -> assertThat(output).doesNotContain("[pause] 수신: while-paused"));

		assertThat(this.mvc.post().uri("/api/listener/resume")).hasStatusOk();
		await().untilAsserted(() -> assertThat(output).contains("[pause] 수신: while-paused"));
	}

}

package com.example.kafka.manualack;

import com.example.kafka.KafkaExampleTest;
import com.example.kafka.admin.TopicAdminService;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.test.web.servlet.assertj.MockMvcTester;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@KafkaExampleTest
class ManualAckTests {

	@Autowired
	private MockMvcTester mvc;

	@Autowired
	private TopicAdminService adminService;

	@Test
	@DisplayName("nack한 메시지는 다시 받고, 모두 처리하면 lag이 0이 된다")
	void nackThenAcknowledge(CapturedOutput output) {
		assertThat(this.mvc.post().uri("/api/manual-ack").param("message", "retry-me")).hasStatus2xxSuccessful();

		await().untilAsserted(() -> assertThat(output).containsSubsequence("[manual-ack] nack, 1초 뒤 다시 받음: retry-me",
				"[manual-ack] 처리 완료 후 커밋: retry-me"));
		await().untilAsserted(() -> assertThat(this.adminService.lag("manual-ack-group")).singleElement()
			.satisfies((lag) -> {
				assertThat(lag.committedOffset()).isPositive();
				assertThat(lag.lag()).isZero();
			}));
	}

}

package com.example.kafka.sharegroup;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;

import com.example.kafka.KafkaExampleTest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.test.web.servlet.assertj.MockMvcTester;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@KafkaExampleTest
class ShareGroupTests {

	private static final Duration TIMEOUT = Duration.ofSeconds(20);

	@Autowired
	private MockMvcTester mvc;

	@Test
	@DisplayName("파티션이 1개여도 여러 컨슈머가 메시지를 나눠 처리한다")
	void shareOnePartition(CapturedOutput output) {
		send("work", 20);
		await().atMost(TIMEOUT)
			.untilAsserted(() -> assertThat(find(output, "처리 완료: (work-\\d+) ")).doesNotHaveDuplicates().hasSize(20));

		// 시작 직후에는 먼저 합류한 컨슈머가 혼자 처리할 수 있으므로, 나뉠 때까지 메시지를 더 보낸다.
		await().atMost(TIMEOUT).pollInterval(Duration.ofSeconds(1)).untilAsserted(() -> {
			send("more", 9);
			assertThat(Set.copyOf(find(output, "thread=(share-C-\\d+)"))).hasSizeGreaterThan(1);
		});
	}

	@Test
	@DisplayName("release한 메시지는 다시 전달되고, reject한 메시지는 다시 오지 않는다")
	void releaseAndReject(CapturedOutput output) {
		send("release-me", 1);
		send("reject-me", 1);

		await().atMost(TIMEOUT)
			.untilAsserted(() -> assertThat(output)
				.containsSubsequence("release, 다른 컨슈머가 다시 받음: release-me-1 (전달 횟수=1)",
						"처리 완료: release-me-1 (전달 횟수=2"));
		// release였다면 곧바로 다시 전달되므로, 잠시 지켜보며 한 번만 받는지 확인한다.
		await().during(Duration.ofSeconds(2))
			.atMost(TIMEOUT)
			.untilAsserted(() -> assertThat(find(output, "reject, 다시 받지 않음: (reject-me-1)")).hasSize(1));
	}

	private static List<String> find(CapturedOutput output, String regex) {
		return Pattern.compile(regex).matcher(output).results().map((match) -> match.group(1)).toList();
	}

	private void send(String message, int count) {
		assertThat(
				this.mvc.post().uri("/api/share-group").param("message", message).param("count", String.valueOf(count)))
			.hasStatus2xxSuccessful();
	}

}

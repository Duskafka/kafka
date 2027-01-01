package com.example.kafka.streams;

import org.apache.kafka.streams.errors.InvalidStateStoreException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import org.springframework.http.HttpStatus;
import org.springframework.kafka.streams.KafkaStreamsInteractiveQueryService;
import org.springframework.test.web.servlet.assertj.MockMvcTester;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.mock;

class StreamsControllerTests {

	private final KafkaStreamsInteractiveQueryService queryService = mock();

	private final MockMvcTester mvc = MockMvcTester.of(new StreamsController(null, this.queryService));

	@Test
	@DisplayName("저장소가 아직 준비되지 않았으면 503으로 응답한다")
	void storeNotReady() {
		// 조회 서비스는 재시도가 끝나면 원인 예외를 IllegalStateException으로 감싸서 던진다.
		given(this.queryService.retrieveQueryableStore(anyString(), any()))
			.willThrow(new IllegalStateException("retry exhausted", new InvalidStateStoreException("rebalancing")));

		assertThat(this.mvc.get().uri("/api/streams/sales/keyboard")).hasStatus(HttpStatus.SERVICE_UNAVAILABLE);
	}

	@Test
	@DisplayName("그 밖의 내부 오류는 503으로 숨기지 않는다")
	void otherFailure() {
		given(this.queryService.retrieveQueryableStore(anyString(), any())).willThrow(new IllegalStateException("bug"));

		assertThat(this.mvc.get().uri("/api/streams/sales/keyboard")).hasFailed()
			.failure()
			.hasRootCauseInstanceOf(IllegalStateException.class);
	}

}

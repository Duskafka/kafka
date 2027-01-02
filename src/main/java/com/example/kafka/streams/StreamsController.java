package com.example.kafka.streams;

import com.example.kafka.common.JsonKafkaConfig;
import com.example.kafka.common.OrderEvent;
import com.example.kafka.common.Topics;
import org.apache.kafka.streams.errors.InvalidStateStoreException;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.streams.KafkaStreamsInteractiveQueryService;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/streams")
public class StreamsController {

	private final KafkaTemplate<String, Object> jsonKafkaTemplate;

	private final KafkaStreamsInteractiveQueryService queryService;

	public StreamsController(@Qualifier(JsonKafkaConfig.TEMPLATE) KafkaTemplate<String, Object> jsonKafkaTemplate,
			KafkaStreamsInteractiveQueryService queryService) {
		this.jsonKafkaTemplate = jsonKafkaTemplate;
		this.queryService = queryService;
	}

	@PostMapping("/orders")
	@ResponseStatus(HttpStatus.ACCEPTED)
	void send(@RequestBody OrderEvent order) {
		this.jsonKafkaTemplate.send(Topics.STREAMS_ORDERS, order.orderId(), order);
	}

	/** DB 없이 Streams의 상태 저장소에서 현재 집계값을 바로 읽는다. */
	@GetMapping("/sales/{product}")
	Sales sales(@PathVariable String product) {
		ReadOnlyKeyValueStore<String, Long> store = this.queryService
			.retrieveQueryableStore(SalesStreamConfig.SALES_STORE, QueryableStoreTypes.keyValueStore());
		Long total = store.get(product);
		return new Sales(product, (total != null) ? total : 0);
	}

	/**
	 * 시작 직후나 리밸런싱 중에는 저장소를 잠시 조회할 수 없다. 앱을 여러 개 띄웠다면 집계를 맡은 앱에서만 조회된다. 둘 다 서버 오류가
	 * 아니므로 503으로 알린다.
	 */
	@ExceptionHandler
	ProblemDetail handle(InvalidStateStoreException ex) {
		return ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE,
				"이 앱에는 지금 조회할 수 있는 집계가 없습니다. 잠시 뒤 다시 시도하거나, 앱을 여러 개 띄웠다면 다른 앱에 요청하세요.");
	}

	public record Sales(String product, long total) {
	}

}

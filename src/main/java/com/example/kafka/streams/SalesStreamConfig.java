package com.example.kafka.streams;

import com.example.kafka.common.OrderEvent;
import com.example.kafka.common.Topics;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.state.KeyValueStore;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.kafka.config.StreamsBuilderFactoryBeanConfigurer;
import org.springframework.kafka.streams.KafkaStreamsInteractiveQueryService;
import org.springframework.kafka.support.serializer.JacksonJsonSerde;

/**
 * 토픽을 입력으로 받아 계속 변환하고 집계하는 Kafka Streams 예제.
 *
 * <pre>
 * orders ─┬─ 금액이 100,000 이상인 주문만 ──────────→ large-orders
 *         └─ 상품별로 묶어 금액 합계 (KTable) ──────→ sales
 * </pre>
 */
@Configuration(proxyBeanMethods = false)
@EnableKafkaStreams
public class SalesStreamConfig {

	static final String SALES_STORE = "sales-by-product";

	static final long LARGE_ORDER_AMOUNT = 100_000;

	@Autowired
	void buildTopology(StreamsBuilder builder) {
		Serde<String> stringSerde = Serdes.String();
		Serde<Long> longSerde = Serdes.Long();
		Serde<OrderEvent> orderSerde = new JacksonJsonSerde<>(OrderEvent.class);

		KStream<String, OrderEvent> orders = builder.stream(Topics.STREAMS_ORDERS,
				Consumed.with(stringSerde, orderSerde));

		orders.filter((key, order) -> order.amount() >= LARGE_ORDER_AMOUNT)
			.to(Topics.STREAMS_LARGE_ORDERS, Produced.with(stringSerde, orderSerde));

		// 집계 상태는 로컬 저장소에 두고 변경 내역을 Kafka 토픽(changelog)에도 기록하므로, 재시작해도 이어서 집계한다.
		KTable<String, Long> salesByProduct = orders
			.groupBy((key, order) -> order.product(), Grouped.with(stringSerde, orderSerde))
			.aggregate(() -> 0L, (product, order, total) -> total + order.amount(),
					Materialized.<String, Long, KeyValueStore<Bytes, byte[]>>as(SALES_STORE)
						.withKeySerde(stringSerde)
						.withValueSerde(longSerde));

		salesByProduct.toStream()
			.mapValues(String::valueOf)
			.to(Topics.STREAMS_SALES, Produced.with(stringSerde, stringSerde));
	}

	/**
	 * 종료할 때 그룹에서 바로 나간다. 기본값은 잠깐의 재시작으로 작업이 재배정되지 않도록 그룹에 남는 것인데, 그러면 앱을 다시 켰을 때
	 * 이전 멤버가 만료될 때까지(최대 45초) 처리가 멈춘다.
	 */
	@Bean
	static StreamsBuilderFactoryBeanConfigurer leaveGroupOnClose() {
		return (factoryBean) -> factoryBean.setLeaveGroupOnClose(true);
	}

	/** 상태 저장소를 DB처럼 조회할 수 있게 해 준다. */
	@Bean
	KafkaStreamsInteractiveQueryService interactiveQueryService(StreamsBuilderFactoryBean streamsBuilderFactoryBean) {
		return new KafkaStreamsInteractiveQueryService(streamsBuilderFactoryBean);
	}

}

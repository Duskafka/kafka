package com.example.kafka.tracing;

import io.micrometer.common.KeyValues;

import org.springframework.kafka.support.micrometer.KafkaRecordSenderContext;
import org.springframework.kafka.support.micrometer.KafkaTemplateObservation.DefaultKafkaTemplateObservationConvention;

/** 보내는 쪽 지표에도 대시보드가 쓰는 이름표를 다시 붙인다. {@link ListenerMetricTags} 참고. */
class TemplateMetricTags extends DefaultKafkaTemplateObservationConvention {

	@Override
	public KeyValues getLowCardinalityKeyValues(KafkaRecordSenderContext context) {
		return super.getLowCardinalityKeyValues(context).and(ListenerMetricTags.resultTags(context.getError()));
	}

}

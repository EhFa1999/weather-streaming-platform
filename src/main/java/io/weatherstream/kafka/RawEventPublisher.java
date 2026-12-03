package io.weatherstream.kafka;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.weatherstream.ingestion.RawWeatherEvent;
import io.weatherstream.metrics.PipelineMetrics;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;

import static net.logstash.logback.argument.StructuredArguments.kv;

/**
 * Writes {@link RawWeatherEvent}s as JSON. Key = {@code city_id}; record timestamp = {@code produced_at}
 * (so on a CreateTime topic the Kafka timestamp equals the producer time; on a LogAppendTime topic the
 * broker overwrites it).
 */
public final class RawEventPublisher implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(RawEventPublisher.class);

    private final Producer<String, String> producer;
    private final TopicResolver topics;
    private final ObjectMapper mapper;
    private final PipelineMetrics metrics;

    public RawEventPublisher(Producer<String, String> producer, TopicResolver topics, ObjectMapper mapper,
                             PipelineMetrics metrics) {
        this.producer = producer;
        this.topics = topics;
        this.mapper = mapper;
        this.metrics = metrics;
    }

    /** Asynchronous send; the result is reported through metrics and logs. */
    public void publish(RawWeatherEvent event) throws JsonProcessingException {
        String topic = topics.rawTopicFor(event.cityId());
        String value = mapper.writeValueAsString(event);
        long producedAtMs = event.producedAt().toEpochMilli();

        if (event.observationTime() != null) {
            metrics.observationAge(event.cityId(), Duration.between(event.observationTime(), event.producedAt()));
        }
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, null, producedAtMs, event.cityId(), value);
        producer.send(record, (metadata, exception) -> onAcknowledged(event, metadata, exception));
    }

    private void onAcknowledged(RawWeatherEvent event, RecordMetadata metadata, Exception exception) {
        if (exception != null) {
            metrics.producerError(event.cityId(), "ack");
            log.error("Kafka send failed {}", kv("city", event.cityId()), exception);
            return;
        }
        metrics.recordProduced(event.cityId(), metadata.topic());
        if (metadata.hasTimestamp()) {
            // ProducerLatency = KafkaTimestamp - produced_at
            metrics.producerLatency(event.cityId(),
                    Duration.ofMillis(metadata.timestamp() - event.producedAt().toEpochMilli()));
        }
        log.debug("Published {} {} {} {}", kv("city", event.cityId()), kv("topic", metadata.topic()),
                kv("partition", metadata.partition()), kv("offset", metadata.offset()));
    }

    public void flush() {
        producer.flush();
    }

    @Override
    public void close() {
        producer.flush();
        producer.close(Duration.ofSeconds(10));
    }
}

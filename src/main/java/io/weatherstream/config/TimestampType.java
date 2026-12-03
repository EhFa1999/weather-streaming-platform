package io.weatherstream.config;

import com.fasterxml.jackson.annotation.JsonCreator;

import java.util.Locale;

/** Kafka topic-level {@code message.timestamp.type}. */
public enum TimestampType {
    /** Timestamp supplied by the producer. */
    CREATE_TIME("CreateTime"),
    /** Timestamp assigned by the broker when the record is appended to the log. */
    LOG_APPEND_TIME("LogAppendTime");

    private final String kafkaValue;

    TimestampType(String kafkaValue) {
        this.kafkaValue = kafkaValue;
    }

    /** Value to use for the Kafka topic config {@code message.timestamp.type}. */
    public String kafkaValue() {
        return kafkaValue;
    }

    /** Accepts {@code CreateTime}, {@code CREATE_TIME}, {@code createtime}, ... */
    @JsonCreator
    public static TimestampType fromString(String value) {
        String normalized = value.replace("_", "").toLowerCase(Locale.ROOT);
        for (TimestampType type : values()) {
            if (type.kafkaValue.toLowerCase(Locale.ROOT).equals(normalized)) {
                return type;
            }
        }
        throw new IllegalArgumentException("Unknown timestamp type '" + value + "' (use CreateTime or LogAppendTime)");
    }
}

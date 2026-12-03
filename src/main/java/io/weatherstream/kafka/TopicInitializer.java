package io.weatherstream.kafka;

import io.weatherstream.config.AppConfig;
import io.weatherstream.config.TimestampType;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.TopicExistsException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;

import static net.logstash.logback.argument.StructuredArguments.kv;

/** Creates missing topics at startup. Existing topics are left untouched (a differing timestamp type is only reported). */
public final class TopicInitializer {

    private static final Logger log = LoggerFactory.getLogger(TopicInitializer.class);
    private static final int ATTEMPTS = 10;
    private static final long RETRY_DELAY_MS = 3_000;

    private final AppConfig.Kafka config;

    public TopicInitializer(AppConfig.Kafka config) {
        this.config = config;
    }

    public void ensureTopics(Map<String, TimestampType> topics) throws Exception {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());
        props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "15000");
        props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "30000");

        try (Admin admin = Admin.create(props)) {
            Set<String> existing = withRetry(() -> admin.listTopics().names().get());
            AppConfig.TopicCreation creation = config.topicCreation();

            List<NewTopic> toCreate = new ArrayList<>();
            for (Map.Entry<String, TimestampType> entry : topics.entrySet()) {
                String name = entry.getKey();
                TimestampType type = entry.getValue();
                if (existing.contains(name)) {
                    warnIfTimestampTypeDiffers(admin, name, type);
                    continue;
                }
                toCreate.add(new NewTopic(name, creation.partitions(), (short) creation.replicationFactor())
                        .configs(Map.of(
                                TopicConfig.MESSAGE_TIMESTAMP_TYPE_CONFIG, type.kafkaValue(),
                                TopicConfig.RETENTION_MS_CONFIG, String.valueOf(creation.retentionMs()))));
            }
            if (toCreate.isEmpty()) {
                log.info("All topics already exist");
                return;
            }
            try {
                withRetry(() -> admin.createTopics(toCreate).all().get());
                toCreate.forEach(t -> log.info("Created topic {} {} {}", kv("topic", t.name()),
                        kv("partitions", t.numPartitions()), kv("timestamp_type", t.configs().get(TopicConfig.MESSAGE_TIMESTAMP_TYPE_CONFIG))));
            } catch (ExecutionException e) {
                if (!(e.getCause() instanceof TopicExistsException)) {
                    throw e;
                }
                log.info("Topics were created concurrently by another process");
            }
        }
    }

    private void warnIfTimestampTypeDiffers(Admin admin, String topic, TimestampType expected) {
        try {
            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, topic);
            Config actual = admin.describeConfigs(List.of(resource)).all().get().get(resource);
            ConfigEntry entry = actual == null ? null : actual.get(TopicConfig.MESSAGE_TIMESTAMP_TYPE_CONFIG);
            if (entry != null && !expected.kafkaValue().equals(entry.value())) {
                log.warn("Topic exists with a different timestamp type; delete it to apply the new setting {} {} {}",
                        kv("topic", topic), kv("actual", entry.value()), kv("configured", expected.kafkaValue()));
            }
        } catch (Exception e) {
            log.debug("Could not describe topic {}", topic, e);
        }
    }

    private static <T> T withRetry(Callable<T> action) throws Exception {
        Exception last = null;
        for (int attempt = 1; attempt <= ATTEMPTS; attempt++) {
            try {
                return action.call();
            } catch (ExecutionException e) {
                if (e.getCause() instanceof TopicExistsException) {
                    throw e;
                }
                last = e;
                log.warn("Kafka admin call failed (attempt {}/{}): {}", attempt, ATTEMPTS, e.getCause().toString());
                Thread.sleep(RETRY_DELAY_MS);
            }
        }
        throw last;
    }
}

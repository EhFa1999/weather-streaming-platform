package io.weatherstream.config;

import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Loads {@code application.yml} (classpath, or the file named by {@code CONFIG_FILE}).
 *
 * <p>Supported overrides, in addition to {@code ${ENV_VAR:default}} placeholders inside the YAML:
 * <ul>
 *   <li>{@code WEATHER_CITIES} - {@code id:name:lat:lon;id:name:lat:lon;...} replaces the city list.</li>
 *   <li>{@code KAFKA_PRODUCER_<NAME>} - sets Kafka producer property {@code <name>} with '_' mapped to '.',
 *       e.g. {@code KAFKA_PRODUCER_LINGER_MS=5} sets {@code linger.ms=5}.</li>
 * </ul>
 */
public final class ConfigLoader {

    private static final Pattern PLACEHOLDER = Pattern.compile("\\$\\{([A-Za-z0-9_]+)(?::([^}]*))?}");
    private static final Pattern CITY_ID = Pattern.compile("[a-z0-9_]+");
    private static final String PRODUCER_ENV_PREFIX = "KAFKA_PRODUCER_";

    private ConfigLoader() {
    }

    public static AppConfig load() {
        return load(System.getenv());
    }

    public static AppConfig load(Map<String, String> env) {
        try {
            return parse(readConfigText(env.get("CONFIG_FILE")), env);
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot read configuration", e);
        }
    }

    public static AppConfig parse(String yamlText, Map<String, String> env) {
        String resolved = resolvePlaceholders(yamlText, env);
        ObjectMapper mapper = yamlMapper();
        try {
            ObjectNode root = (ObjectNode) mapper.readTree(resolved);
            applyCityOverride(root, env.get("WEATHER_CITIES"), mapper);
            applyProducerOverrides(root, env);
            AppConfig config = mapper.treeToValue(root, AppConfig.class);
            validate(config);
            return config;
        } catch (IOException e) {
            throw new IllegalArgumentException("Invalid configuration: " + e.getMessage(), e);
        }
    }

    // ---------------------------------------------------------------- loading

    private static String readConfigText(String configFile) throws IOException {
        if (configFile != null && !configFile.isBlank()) {
            return Files.readString(Path.of(configFile), StandardCharsets.UTF_8);
        }
        try (InputStream in = ConfigLoader.class.getResourceAsStream("/application.yml")) {
            if (in == null) {
                throw new IOException("application.yml not found on classpath");
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    /** Replaces {@code ${NAME:default}}; comment lines are left untouched. Unset or empty env vars use the default. */
    static String resolvePlaceholders(String text, Map<String, String> env) {
        StringBuilder out = new StringBuilder();
        for (String line : text.split("\n", -1)) {
            if (line.stripLeading().startsWith("#")) {
                out.append(line).append('\n');
                continue;
            }
            Matcher m = PLACEHOLDER.matcher(line);
            StringBuilder resolved = new StringBuilder();
            while (m.find()) {
                String value = env.get(m.group(1));
                if (value == null || value.isEmpty()) {
                    value = m.group(2);
                }
                if (value == null) {
                    throw new IllegalArgumentException(
                            "Environment variable " + m.group(1) + " is required but not set");
                }
                m.appendReplacement(resolved, Matcher.quoteReplacement(value));
            }
            m.appendTail(resolved);
            out.append(resolved).append('\n');
        }
        return out.toString();
    }

    private static ObjectMapper yamlMapper() {
        return new ObjectMapper(new YAMLFactory())
                .setPropertyNamingStrategy(PropertyNamingStrategies.KEBAB_CASE)
                .enable(MapperFeature.ACCEPT_CASE_INSENSITIVE_ENUMS);
    }

    private static void applyCityOverride(ObjectNode root, String spec, ObjectMapper mapper) {
        if (spec == null || spec.isBlank()) {
            return;
        }
        ArrayNode cities = mapper.createArrayNode();
        for (String entry : spec.split(";")) {
            if (entry.isBlank()) {
                continue;
            }
            String[] parts = entry.trim().split(":");
            if (parts.length != 4) {
                throw new IllegalArgumentException(
                        "WEATHER_CITIES entry '" + entry + "' must look like id:name:latitude:longitude");
            }
            try {
                cities.addObject()
                        .put("id", parts[0].trim())
                        .put("name", parts[1].trim())
                        .put("latitude", Double.parseDouble(parts[2].trim()))
                        .put("longitude", Double.parseDouble(parts[3].trim()));
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("WEATHER_CITIES entry '" + entry + "' has a non-numeric coordinate");
            }
        }
        root.set("cities", cities);
    }

    private static void applyProducerOverrides(ObjectNode root, Map<String, String> env) {
        env.forEach((name, value) -> {
            if (name.startsWith(PRODUCER_ENV_PREFIX) && name.length() > PRODUCER_ENV_PREFIX.length()
                    && value != null && !value.isBlank()) {
                String property = name.substring(PRODUCER_ENV_PREFIX.length()).toLowerCase(Locale.ROOT).replace('_', '.');
                root.withObject("/kafka/producer").put(property, value);
            }
        });
    }

    // ------------------------------------------------------------- validation

    static void validate(AppConfig c) {
        require(c.weatherApi() != null && c.weatherApi().baseUrl() != null, "weather-api.base-url is required");
        require(c.weatherApi().currentVariables() != null && !c.weatherApi().currentVariables().isEmpty(),
                "weather-api.current-variables must not be empty");
        require(c.weatherApi().rateLimit().maxRequestsPerMinute() >= 1, "rate-limit.max-requests-per-minute must be >= 1");
        require(c.weatherApi().rateLimit().maxRequestsPerDay() >= 1, "rate-limit.max-requests-per-day must be >= 1");
        require(c.weatherApi().retry().maxAttempts() >= 1, "retry.max-attempts must be >= 1");

        require(c.cities() != null && !c.cities().isEmpty(), "at least one city must be configured");
        Set<String> ids = new HashSet<>();
        for (AppConfig.City city : c.cities()) {
            require(city.id() != null && CITY_ID.matcher(city.id()).matches(),
                    "city id '" + city.id() + "' must match [a-z0-9_]+ (it is used in topic names)");
            require(ids.add(city.id()), "duplicate city id '" + city.id() + "'");
            require(city.latitude() >= -90 && city.latitude() <= 90, "latitude of " + city.id() + " out of range");
            require(city.longitude() >= -180 && city.longitude() <= 180, "longitude of " + city.id() + " out of range");
        }

        require(c.ingestion().pollIntervalMs() >= 1000, "ingestion.poll-interval-ms must be >= 1000");
        require(c.ingestion().publishIntervalMs() >= 0, "ingestion.publish-interval-ms must be >= 0");
        require(c.ingestion().queueCapacity() >= 1, "ingestion.queue-capacity must be >= 1");

        require(c.kafka().bootstrapServers() != null && !c.kafka().bootstrapServers().isBlank(),
                "kafka.bootstrap-servers is required");
        require(c.kafka().topicCreation().partitions() >= 1, "topic-creation.partitions must be >= 1");
        require(c.kafka().topicCreation().replicationFactor() >= 1, "topic-creation.replication-factor must be >= 1");
        require(c.kafka().topics().perCityPattern().contains("<city_id>"),
                "kafka.topics.per-city-pattern must contain <city_id>");
        require(c.metrics().port() > 0 && c.metrics().path().startsWith("/"), "metrics.port/path invalid");
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalArgumentException("Invalid configuration: " + message);
        }
    }
}

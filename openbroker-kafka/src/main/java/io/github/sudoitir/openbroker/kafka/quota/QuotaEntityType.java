package io.github.sudoitir.openbroker.kafka.quota;

/** What a quota is set for. Kafka's own names are kept, so a limit and its entity read as they do in Kafka's tools. */
public enum QuotaEntityType {
    USER("user"),
    CLIENT_ID("client-id"),
    IP("ip");

    private final String kafkaName;

    QuotaEntityType(String kafkaName) {
        this.kafkaName = kafkaName;
    }

    /** The name Kafka gives this entity type, such as {@code client-id}. */
    public String kafkaName() {
        return kafkaName;
    }

    static QuotaEntityType ofKafka(String name) {
        for (QuotaEntityType type : values()) {
            if (type.kafkaName.equals(name)) {
                return type;
            }
        }
        throw new IllegalArgumentException("Not a quota entity type: " + name);
    }
}

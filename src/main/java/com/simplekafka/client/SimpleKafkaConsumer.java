package com.simplekafka.client;

import java.io.IOException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import com.simplekafka.broker.Protocol;
import com.simplekafka.broker.Protocol.FetchResult;

/**
 * Reads partitions from their leaders, remembering how far it has read in each.
 * Offsets are contiguous, so the next offset is the last one plus the number of messages read.
 *
 * shortcut: positions live in memory only; Kafka stores them per consumer group on the
 * brokers. Upgrade when a consumer must resume where it left off after a restart.
 */
public class SimpleKafkaConsumer {
    private static final int MAX_BYTES = 1024 * 1024;

    private final SimpleKafkaClient client;
    private final Map<String, Long> positions = new HashMap<>();

    public SimpleKafkaConsumer(SimpleKafkaClient client) {
        this.client = client;
    }

    public void seek(String topic, int partition, long offset) {
        positions.put(topic + "-" + partition, offset);
    }

    /**
     * The next batch of messages (possibly empty), advancing this consumer's position
     */
    public List<byte[]> poll(String topic, int partition) throws IOException {
        String key = topic + "-" + partition;
        long offset = positions.getOrDefault(key, 0L);
        FetchResult result = Protocol.decodeFetchResponse(
                client.sendToLeader(topic, partition, Protocol.encodeFetchRequest(topic, partition, offset, MAX_BYTES)));
        if (!result.isSuccess()) {
            client.refreshMetadata(); // most likely the leader moved
            throw new IOException(result.getError());
        }
        positions.put(key, offset + result.getMessageCount());
        return Arrays.asList(result.getMessages());
    }
}

package com.simplekafka.client;

import java.io.IOException;

import com.simplekafka.broker.Protocol;
import com.simplekafka.broker.Protocol.ProduceResult;

/**
 * Sends messages to partition leaders. If the leader has moved or died, it refreshes
 * the metadata and retries until the controller has elected a new leader.
 */
public class SimpleKafkaProducer {
    private static final long RETRY_FOR_MILLIS = 20_000; // longer than a ZooKeeper session timeout
    private static final long RETRY_PAUSE_MILLIS = 500;

    private final SimpleKafkaClient client;

    public SimpleKafkaProducer(SimpleKafkaClient client) {
        this.client = client;
    }

    /**
     * @return the offset the message was stored at
     */
    public long send(String topic, int partition, byte[] value) throws IOException, InterruptedException {
        long deadline = System.currentTimeMillis() + RETRY_FOR_MILLIS;
        String lastError = "no attempt made";
        while (System.currentTimeMillis() < deadline) {
            try {
                ProduceResult result = Protocol.decodeProduceResponse(
                        client.sendToLeader(topic, partition, Protocol.encodeProduceRequest(topic, partition, value)));
                if (result.isSuccess()) {
                    return result.getOffset();
                }
                lastError = result.getError();
            } catch (IOException e) {
                lastError = e.getMessage();
            }
            Thread.sleep(RETRY_PAUSE_MILLIS);
            refreshQuietly();
        }
        throw new IOException("send to " + topic + "-" + partition + " failed: " + lastError);
    }

    private void refreshQuietly() {
        try {
            client.refreshMetadata();
        } catch (IOException ignored) {
            // every broker unreachable right now; the next attempt tries again
        }
    }
}

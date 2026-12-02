package com.simplekafka.client;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import com.simplekafka.broker.Protocol.PartitionMetadata;

/**
 * End-to-end check, run once per "round":
 *   1. create the topic "orders" (3 partitions, 2 replicas each) if it doesn't exist
 *   2. produce 5 messages to every partition, tagged with the round number
 *   3. read every partition from offset 0 and check that all rounds so far are there, in order
 *
 * Usage: Demo <bootstrap host:port,...> <round>
 * Running round 2 after stopping a broker shows failover: writes and reads go to the new
 * leaders and nothing from round 1 is lost.
 */
public class Demo {
    private static final String TOPIC = "orders";
    private static final int PARTITIONS = 3;
    private static final short REPLICATION = 2;
    private static final int PER_ROUND = 5;

    public static void main(String[] args) throws Exception {
        String bootstrap = args[0];
        int round = Integer.parseInt(args[1]);

        try (SimpleKafkaClient client = new SimpleKafkaClient(bootstrap)) {
            if (!client.topicExists(TOPIC)) {
                client.createTopic(TOPIC, PARTITIONS, REPLICATION);
                System.out.println("created topic " + TOPIC + " (" + PARTITIONS + " partitions, " + REPLICATION + " replicas)");
            }

            SimpleKafkaProducer producer = new SimpleKafkaProducer(client);
            SimpleKafkaConsumer consumer = new SimpleKafkaConsumer(client);
            boolean allGood = true;
            for (int partition = 0; partition < PARTITIONS; partition++) {
                produceRound(producer, partition, round);
                allGood = checkPartition(client, consumer, partition, round) && allGood;
            }

            System.out.println(allGood ? "OK: every message from every round is readable" : "FAILED");
            System.exit(allGood ? 0 : 1);
        }
    }

    private static String message(int round, int partition, int index) {
        return "round" + round + "-p" + partition + "-" + index;
    }

    private static void produceRound(SimpleKafkaProducer producer, int partition, int round) throws Exception {
        for (int index = 0; index < PER_ROUND; index++) {
            byte[] value = message(round, partition, index).getBytes(StandardCharsets.UTF_8);
            producer.send(TOPIC, partition, value);
        }
    }

    /**
     * Read the whole partition and compare it with what rounds 1..round should have written
     */
    private static boolean checkPartition(SimpleKafkaClient client, SimpleKafkaConsumer consumer,
                                          int partition, int round) throws Exception {
        List<String> expected = new ArrayList<>();
        for (int index = 0; index < round * PER_ROUND; index++) {
            expected.add(message(index / PER_ROUND + 1, partition, index % PER_ROUND));
        }

        consumer.seek(TOPIC, partition, 0);
        List<String> actual = readAll(consumer, partition);
        PartitionMetadata metadata = client.partition(TOPIC, partition);
        boolean matches = actual.equals(expected);
        System.out.printf("partition %d: leader=broker %d replicas=%s messages=%d %s%n",
                partition, metadata.getLeader(), metadata.getReplicas(), actual.size(), matches ? "ok" : "MISMATCH");
        return matches;
    }

    private static List<String> readAll(SimpleKafkaConsumer consumer, int partition) throws Exception {
        List<String> messages = new ArrayList<>();
        List<byte[]> batch = pollWithRetry(consumer, partition);
        while (!batch.isEmpty()) {
            messages.addAll(asText(batch));
            batch = pollWithRetry(consumer, partition);
        }
        return messages;
    }

    private static List<String> asText(List<byte[]> batch) {
        List<String> text = new ArrayList<>();
        for (byte[] value : batch) {
            text.add(new String(value, StandardCharsets.UTF_8));
        }
        return text;
    }

    private static List<byte[]> pollWithRetry(SimpleKafkaConsumer consumer, int partition) throws Exception {
        IOException lastFailure = null;
        for (int attempt = 0; attempt < 40; attempt++) {
            try {
                return consumer.poll(TOPIC, partition);
            } catch (IOException e) {
                lastFailure = e; // leader moving; metadata was refreshed, try again shortly
                Thread.sleep(500);
            }
        }
        throw lastFailure;
    }
}

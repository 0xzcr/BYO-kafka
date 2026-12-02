package com.simplekafka.broker;

import java.util.ArrayList;
import java.util.List;

import com.simplekafka.broker.Protocol.PartitionMetadata;

/**
 * How a topic's partitions are stored in ZooKeeper, as the data of /topics/<name>.
 *
 * Format: one entry per partition, separated by ';', each "id:leader:replica,replica,..."
 * For example "0:1:1,2;1:2:2,3" is two partitions, led by brokers 1 and 2.
 */
public final class Assignment {

    private Assignment() {
    }

    /**
     * Spread a new topic over the brokers: partition p is stored on `replicationFactor`
     * consecutive brokers starting at position p, and the first of them leads it.
     * That puts the leaders of consecutive partitions on different brokers.
     */
    public static List<PartitionMetadata> spread(int numPartitions, int replicationFactor, List<Integer> brokerIds) {
        List<PartitionMetadata> partitions = new ArrayList<>();
        for (int id = 0; id < numPartitions; id++) {
            partitions.add(placePartition(id, replicationFactor, brokerIds));
        }
        return partitions;
    }

    private static PartitionMetadata placePartition(int id, int replicationFactor, List<Integer> brokerIds) {
        List<Integer> replicas = new ArrayList<>();
        for (int i = 0; i < replicationFactor; i++) {
            replicas.add(brokerIds.get((id + i) % brokerIds.size()));
        }
        return new PartitionMetadata(id, replicas.get(0), replicas);
    }

    public static String serialize(List<PartitionMetadata> partitions) {
        List<String> entries = new ArrayList<>();
        for (PartitionMetadata partition : partitions) {
            entries.add(serializePartition(partition));
        }
        return String.join(";", entries);
    }

    private static String serializePartition(PartitionMetadata partition) {
        List<String> replicas = new ArrayList<>();
        for (int replica : partition.getReplicas()) {
            replicas.add(String.valueOf(replica));
        }
        return partition.getId() + ":" + partition.getLeader() + ":" + String.join(",", replicas);
    }

    public static List<PartitionMetadata> parse(String data) {
        List<PartitionMetadata> partitions = new ArrayList<>();
        for (String entry : data.split(";")) {
            partitions.add(parsePartition(entry));
        }
        return partitions;
    }

    private static PartitionMetadata parsePartition(String entry) {
        String[] fields = entry.split(":");
        List<Integer> replicas = new ArrayList<>();
        for (String replica : fields[2].split(",")) {
            replicas.add(Integer.parseInt(replica));
        }
        return new PartitionMetadata(Integer.parseInt(fields[0]), Integer.parseInt(fields[1]), replicas);
    }
}

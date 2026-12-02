package com.simplekafka.broker;

import java.io.EOFException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.logging.Level;
import java.util.logging.Logger;

import com.simplekafka.broker.Protocol.PartitionMetadata;

/**
 * A broker: stores partitions, serves producers and consumers, and replicates to its peers.
 *
 * Cluster state lives in ZooKeeper:
 *   /brokers/<id>   ephemeral, "host:port"; it vanishes when the broker's session dies
 *   /topics/<name>  the partition assignment (see Assignment)
 *
 * Every broker watches both paths. The live broker with the lowest id acts as controller:
 * when a broker disappears it moves leadership of that broker's partitions to a live replica.
 *
 * Writes go to the partition leader, which appends locally, then copies the message to each
 * live follower and waits for its ack before answering the producer.
 */
public class SimpleKafkaBroker {
    private static final Logger LOGGER = Logger.getLogger(SimpleKafkaBroker.class.getName());

    private final BrokerInfo self;
    private final Path dataDir;
    private final ZookeeperClient zookeeper;
    private final ExecutorService connectionThreads = Executors.newCachedThreadPool();

    // what this broker knows about the cluster, kept current by ZooKeeper watches
    private final Map<Integer, BrokerInfo> liveBrokers = new ConcurrentHashMap<>();
    private final Map<String, List<PartitionMetadata>> topics = new ConcurrentHashMap<>();

    // partitions stored here (as leader or follower), keyed "topic-partition"
    private final Map<String, Partition> logs = new ConcurrentHashMap<>();

    // open connections to other brokers, used for replication
    private final Map<Integer, SocketChannel> peerLinks = new HashMap<>();

    public SimpleKafkaBroker(BrokerInfo self, Path dataDir, ZookeeperClient zookeeper) {
        this.self = self;
        this.dataDir = dataDir.resolve("broker-" + self.getId());
        this.zookeeper = zookeeper;
    }

    public static void main(String[] args) throws Exception {
        int id = Integer.parseInt(env("BROKER_ID", "1"));
        String host = env("BROKER_HOST", "localhost");
        int port = Integer.parseInt(env("BROKER_PORT", "9091"));
        String[] zookeeperAddress = env("ZK_CONNECT", "localhost:2181").split(":");
        Path dataDir = Path.of(env("DATA_DIR", "data"));

        ZookeeperClient zookeeper = new ZookeeperClient(zookeeperAddress[0], Integer.parseInt(zookeeperAddress[1]));
        new SimpleKafkaBroker(new BrokerInfo(id, host, port), dataDir, zookeeper).start();
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }

    public void start() throws Exception {
        try (ServerSocketChannel server = ServerSocketChannel.open()) {
            // listen before registering, so no client is pointed at a broker that can't answer yet
            server.bind(new InetSocketAddress(self.getPort()));
            joinCluster();
            LOGGER.info("Broker " + self.getId() + " listening on port " + self.getPort());

            while (true) {
                SocketChannel client = server.accept();
                connectionThreads.submit(() -> serve(client));
            }
        }
    }

    private void joinCluster() throws Exception {
        zookeeper.connect();
        // a clean shutdown closes the session, which deletes our ephemeral node at once
        Runtime.getRuntime().addShutdownHook(new Thread(this::leaveCluster));

        // after a crash, our old node lingers until that session times out; wait it out
        String path = "/brokers/" + self.getId();
        String address = self.getHost() + ":" + self.getPort();
        while (!zookeeper.createEphemeralNode(path, address)) {
            LOGGER.info("Waiting for the previous session of broker " + self.getId() + " to expire");
            Thread.sleep(1000);
        }

        // topics first, so the controller knows every partition before it checks leaders
        zookeeper.watchChildren("/topics", this::onTopicsChanged);
        zookeeper.watchChildren("/brokers", this::onBrokersChanged);
    }

    private void leaveCluster() {
        try {
            zookeeper.close();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // ------------------------------------------------------------------
    // Request handling: one thread per connection, one framed request at a time
    // ------------------------------------------------------------------

    private void serve(SocketChannel client) {
        try (client) {
            while (true) {
                ByteBuffer request = Protocol.readFrame(client);
                Protocol.writeFrame(client, handle(request));
            }
        } catch (EOFException closed) {
            // the other side hung up; nothing to do
        } catch (IOException e) {
            LOGGER.log(Level.WARNING, "Connection error", e);
        }
    }

    private ByteBuffer handle(ByteBuffer request) {
        byte type = request.get();
        try {
            return switch (type) {
                case Protocol.PRODUCE -> handleProduce(request);
                case Protocol.FETCH -> handleFetch(request);
                case Protocol.METADATA -> handleMetadata();
                case Protocol.CREATE_TOPIC -> handleCreateTopic(request);
                case Protocol.REPLICATE -> handleReplicate(request);
                default -> Protocol.encodeError("Unknown request type " + type);
            };
        } catch (Exception e) {
            String message = e.getMessage() == null ? e.toString() : e.getMessage();
            return Protocol.encodeError(message);
        }
    }

    private ByteBuffer handleProduce(ByteBuffer request) throws Exception {
        String topic = Protocol.readString(request);
        int partitionId = request.getInt();
        byte[] value = new byte[request.getInt()];
        request.get(value);

        PartitionMetadata partition = partitionMetadata(topic, partitionId);
        if (partition.getLeader() != self.getId()) {
            return notLeader(topic, partition);
        }
        long offset = log(topic, partitionId).append(value);
        replicateToFollowers(topic, partition, offset, value);
        return Protocol.encodeProduceResponse(offset);
    }

    private ByteBuffer handleFetch(ByteBuffer request) throws Exception {
        String topic = Protocol.readString(request);
        int partitionId = request.getInt();
        long offset = request.getLong();
        int maxBytes = request.getInt();

        PartitionMetadata partition = partitionMetadata(topic, partitionId);
        if (partition.getLeader() != self.getId()) {
            return notLeader(topic, partition);
        }
        return Protocol.encodeFetchResponse(log(topic, partitionId).read(offset, maxBytes));
    }

    private ByteBuffer handleMetadata() throws IOException {
        // sorted so every broker gives the same answer
        Map<Integer, BrokerInfo> brokers = new TreeMap<>(liveBrokers);
        return Protocol.encodeMetadataResponse(brokers.values(), new TreeMap<>(topics));
    }

    private ByteBuffer handleCreateTopic(ByteBuffer request) throws Exception {
        String topic = Protocol.readString(request);
        int numPartitions = request.getInt();
        short replicationFactor = request.getShort();

        String path = "/topics/" + topic;
        if (topics.containsKey(topic) || zookeeper.exists(path)) {
            return Protocol.encodeError("TOPIC_EXISTS: " + topic);
        }
        List<Integer> brokerIds = new ArrayList<>(new TreeMap<>(liveBrokers).keySet());
        if (numPartitions < 1 || replicationFactor < 1 || replicationFactor > brokerIds.size()) {
            return Protocol.encodeError("INVALID: need >= 1 partition and 1.." + brokerIds.size() + " replicas");
        }

        List<PartitionMetadata> partitions = Assignment.spread(numPartitions, replicationFactor, brokerIds);
        zookeeper.createPersistentNode(path, Assignment.serialize(partitions));
        topics.put(topic, partitions); // the /topics watch delivers it to the other brokers
        LOGGER.info("Created topic " + topic + ": " + Assignment.serialize(partitions));
        return Protocol.encodeStatusResponse(Protocol.CREATE_TOPIC_RESPONSE);
    }

    /**
     * Follower side of replication. A follower that missed messages (it was down) answers
     * "GAP <next offset>" and the leader sends it everything from there.
     */
    private ByteBuffer handleReplicate(ByteBuffer request) throws IOException {
        String topic = Protocol.readString(request);
        int partitionId = request.getInt();
        long offset = request.getLong();
        byte[] value = new byte[request.getInt()];
        request.get(value);

        Partition log = log(topic, partitionId);
        if (offset > log.nextOffset()) {
            return Protocol.encodeError("GAP " + log.nextOffset());
        }
        log.appendAt(offset, value);
        return Protocol.encodeStatusResponse(Protocol.REPLICATE_ACK);
    }

    private ByteBuffer notLeader(String topic, PartitionMetadata partition) {
        return Protocol.encodeError("NOT_LEADER: broker " + partition.getLeader()
                + " leads " + topic + "-" + partition.getId());
    }

    private PartitionMetadata partitionMetadata(String topic, int partitionId) {
        List<PartitionMetadata> partitions = topics.get(topic);
        if (partitions == null) {
            throw new IllegalArgumentException("UNKNOWN_TOPIC: " + topic);
        }
        if (partitionId < 0 || partitionId >= partitions.size()) {
            throw new IllegalArgumentException("UNKNOWN_PARTITION: " + topic + "-" + partitionId);
        }
        return partitions.get(partitionId);
    }

    private Partition log(String topic, int partitionId) {
        String key = topic + "-" + partitionId;
        return logs.computeIfAbsent(key, ignored -> openLog(key));
    }

    private Partition openLog(String key) {
        try {
            return new Partition(dataDir.resolve(key + ".log"));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    // ------------------------------------------------------------------
    // Replication (leader side)
    // ------------------------------------------------------------------

    /**
     * Copy a new message to every live follower and wait for each ack.
     * A follower that is down is skipped; it catches up through the GAP reply when it returns.
     *
     * shortcut: no in-sync-replica set or leader epochs, so a follower that diverged (it held a
     * message the old leader never got acked) keeps that message. Upgrade to Kafka-style
     * truncation if unclean failover must be exact.
     */
    private void replicateToFollowers(String topic, PartitionMetadata partition, long offset, byte[] value) {
        for (int follower : partition.getReplicas()) {
            boolean isFollower = follower != self.getId() && liveBrokers.containsKey(follower);
            if (isFollower) {
                replicateTo(follower, topic, partition.getId(), offset, value);
            }
        }
    }

    private void replicateTo(int follower, String topic, int partitionId, long offset, byte[] value) {
        try {
            ByteBuffer request = Protocol.encodeReplicateRequest(topic, partitionId, offset, value);
            String error = sendToPeer(follower, request, Protocol.REPLICATE_ACK);
            if (error != null && error.startsWith("GAP ")) {
                long from = Long.parseLong(error.substring(4));
                catchUp(follower, topic, partitionId, from);
            } else if (error != null) {
                LOGGER.warning("Replication of " + topic + "-" + partitionId + " to broker " + follower + " failed: " + error);
            }
        } catch (IOException e) {
            LOGGER.warning("Broker " + follower + " unreachable for replication: " + e.getMessage());
        }
    }

    /**
     * Send a lagging follower every message it is missing, in order
     */
    private void catchUp(int follower, String topic, int partitionId, long from) throws IOException {
        List<Message> missing = log(topic, partitionId).read(from, Integer.MAX_VALUE);
        for (Message message : missing) {
            ByteBuffer request = Protocol.encodeReplicateRequest(topic, partitionId, message.offset(), message.value());
            String error = sendToPeer(follower, request, Protocol.REPLICATE_ACK);
            if (error != null) {
                throw new IOException("catch-up stopped at offset " + message.offset() + ": " + error);
            }
        }
        LOGGER.info("Broker " + follower + " caught up on " + topic + "-" + partitionId + " from offset " + from);
    }

    /**
     * One request/response with another broker over a reused connection.
     * Returns null on success, otherwise the error text.
     */
    private String sendToPeer(int brokerId, ByteBuffer request, byte expectedType) throws IOException {
        SocketChannel link = peerLink(brokerId);
        synchronized (link) { // one request in flight per connection
            try {
                Protocol.writeFrame(link, request);
                return Protocol.decodeStatusResponse(Protocol.readFrame(link), expectedType);
            } catch (IOException e) {
                link.close();
                synchronized (peerLinks) {
                    peerLinks.remove(brokerId, link);
                }
                throw e;
            }
        }
    }

    private SocketChannel peerLink(int brokerId) throws IOException {
        synchronized (peerLinks) {
            SocketChannel link = peerLinks.get(brokerId);
            if (link != null && link.isOpen()) {
                return link;
            }
            BrokerInfo peer = liveBrokers.get(brokerId);
            if (peer == null) {
                throw new IOException("broker " + brokerId + " is not live");
            }
            link = Protocol.connect(peer.getHost(), peer.getPort());
            peerLinks.put(brokerId, link);
            return link;
        }
    }

    // ------------------------------------------------------------------
    // Cluster membership and leader election (driven by ZooKeeper watches)
    // ------------------------------------------------------------------

    private void onTopicsChanged(List<String> names) {
        for (String name : names) {
            if (!topics.containsKey(name)) {
                refreshTopic(name);
            }
        }
    }

    /**
     * Re-read a topic's assignment, re-arming the one-shot watch so leader changes keep arriving
     */
    private void refreshTopic(String name) {
        String path = "/topics/" + name;
        try {
            zookeeper.watchNode(path, () -> refreshTopic(name));
            topics.put(name, Assignment.parse(zookeeper.getData(path)));
        } catch (Exception e) {
            LOGGER.log(Level.WARNING, "Could not read topic " + name, e);
        }
    }

    private void onBrokersChanged(List<String> children) {
        Map<Integer, BrokerInfo> current = new HashMap<>();
        for (String child : children) {
            BrokerInfo broker = readBroker(child);
            if (broker != null) {
                current.put(broker.getId(), broker);
            }
        }
        liveBrokers.keySet().retainAll(current.keySet());
        liveBrokers.putAll(current);
        LOGGER.info("Live brokers: " + new TreeMap<>(liveBrokers).keySet());

        if (isController()) {
            electLeaders();
        }
    }

    private BrokerInfo readBroker(String child) {
        try {
            String[] address = zookeeper.getData("/brokers/" + child).split(":");
            return new BrokerInfo(Integer.parseInt(child), address[0], Integer.parseInt(address[1]));
        } catch (Exception e) {
            return null; // it left between the listing and the read
        }
    }

    private boolean isController() {
        return !liveBrokers.isEmpty() && Collections.min(liveBrokers.keySet()) == self.getId();
    }

    /**
     * Controller only: every partition whose leader is gone gets a live replica as its new leader
     */
    private void electLeaders() {
        for (String topic : topics.keySet()) {
            try {
                electLeaders(topic);
            } catch (Exception e) {
                LOGGER.log(Level.WARNING, "Leader election failed for " + topic, e);
            }
        }
    }

    private void electLeaders(String topic) throws Exception {
        List<PartitionMetadata> updated = new ArrayList<>();
        boolean changed = false;
        for (PartitionMetadata partition : topics.get(topic)) {
            PartitionMetadata elected = electLeader(partition);
            changed = changed || elected.getLeader() != partition.getLeader();
            updated.add(elected);
        }
        if (changed) {
            zookeeper.setData("/topics/" + topic, Assignment.serialize(updated));
            topics.put(topic, updated);
            LOGGER.info("New leaders for " + topic + ": " + Assignment.serialize(updated));
        }
    }

    private PartitionMetadata electLeader(PartitionMetadata partition) {
        if (liveBrokers.containsKey(partition.getLeader())) {
            return partition;
        }
        for (int replica : partition.getReplicas()) {
            if (liveBrokers.containsKey(replica)) {
                return new PartitionMetadata(partition.getId(), replica, partition.getReplicas());
            }
        }
        return partition; // no replica alive: the partition stays offline until one returns
    }
}

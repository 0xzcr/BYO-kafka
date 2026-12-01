package com.simplekafka.broker;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.UnknownHostException;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;

//defines the wire protocol for the Kafka broker.
public class Protocol {
    // Client request types
    public static final byte PRODUCE = 0x01;
    public static final byte FETCH = 0x02;
    public static final byte METADATA = 0x03;
    public static final byte CREATE_TOPIC = 0x04;

    // Broker response types
    public static final byte PRODUCE_RESPONSE = 0x11; // tell the client 'your message has been stored.'
    public static final byte FETCH_RESPONSE = 0x12;
    public static final byte METADATA_RESPONSE = 0x13;
    public static final byte CREATE_TOPIC_RESPONSE = 0x14;
    public static final byte ERROR_RESPONSE = 0x1F;

    // Internal broker communication
    public static final byte REPLICATE = 0x21; // tell the follower broker - "store this message in your local log."
    public static final byte REPLICATE_ACK = 0x22; //follower says 'replication succeed'
    public static final byte TOPIC_NOTIFICATION = 0x23; // tell other brokers 'a new topic has been created'

    // ------------------------------------------------------------------
    // Framing: every message on the wire is [length: 4 bytes][payload].
    // The payloads below have no end marker of their own, so the length
    // prefix is what tells a reader where one message stops (as in Kafka).
    // ------------------------------------------------------------------

    /**
     * Open a connection, resolving the host name now (a container can change address on restart).
     * A name that doesn't resolve (a stopped container) is an IOException like any unreachable broker.
     */
    public static SocketChannel connect(String host, int port) throws IOException {
        InetSocketAddress address = new InetSocketAddress(host, port);
        if (address.isUnresolved()) {
            throw new UnknownHostException(host);
        }
        return SocketChannel.open(address);
    }

    /**
     * Write one length-prefixed message
     */
    public static void writeFrame(SocketChannel channel, ByteBuffer payload) throws IOException {
        ByteBuffer frame = ByteBuffer.allocate(4 + payload.remaining());
        frame.putInt(payload.remaining());
        frame.put(payload);
        frame.flip();
        while (frame.hasRemaining()) {
            channel.write(frame);
        }
    }

    /**
     * Read one length-prefixed message; EOFException when the other side has closed
     */
    public static ByteBuffer readFrame(SocketChannel channel) throws IOException {
        ByteBuffer header = ByteBuffer.allocate(4);
        readFully(channel, header);
        int length = header.flip().getInt();
        ByteBuffer payload = ByteBuffer.allocate(length);
        readFully(channel, payload);
        return payload.flip();
    }

    private static void readFully(SocketChannel channel, ByteBuffer buffer) throws IOException {
        while (buffer.hasRemaining()) {
            if (channel.read(buffer) < 0) {
                throw new EOFException("connection closed");
            }
        }
    }

    /**
     * Read a [length: 2 bytes][UTF-8 bytes] string, the layout every encoder here uses
     */
    public static String readString(ByteBuffer buffer) {
        byte[] bytes = new byte[buffer.getShort()];
        buffer.get(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private static void writeString(DataOutputStream out, String value) throws IOException {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        out.writeShort(bytes.length);
        out.write(bytes);
    }

    /**
     * Send an error response to the client
     */
    public static void sendErrorResponse(SocketChannel channel, String errorMessage) throws IOException {
        writeFrame(channel, encodeError(errorMessage));
    }

    /**
     * Encode an error response: [ERROR_RESPONSE][length: 2 bytes][message]
     */
    public static ByteBuffer encodeError(String errorMessage) {
        byte[] message = errorMessage.getBytes(StandardCharsets.UTF_8); // byte length, not character count
        ByteBuffer buffer = ByteBuffer.allocate(3 + message.length); // a java byte is 1 byte and a short is 2 bytes; 1+2=3
        buffer.put(ERROR_RESPONSE);
        buffer.putShort((short) message.length);
        buffer.put(message);
        return buffer.flip();
    }

    // ------------------------------------------------------------------
    // Broker-side encoders: the mirror images of the decoders further down
    // ------------------------------------------------------------------

    /**
     * Encode a produce response: [PRODUCE_RESPONSE][offset: 8 bytes][status: 0 = ok]
     */
    public static ByteBuffer encodeProduceResponse(long offset) {
        ByteBuffer buffer = ByteBuffer.allocate(10);
        buffer.put(PRODUCE_RESPONSE);
        buffer.putLong(offset);
        buffer.put((byte) 0);
        return buffer.flip();
    }

    /**
     * Encode a fetch response: [FETCH_RESPONSE][count] then [offset][size][bytes] per message
     */
    public static ByteBuffer encodeFetchResponse(List<Message> messages) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes); // big-endian, the same layout ByteBuffer reads
        out.writeByte(FETCH_RESPONSE);
        out.writeInt(messages.size());
        for (Message message : messages) {
            out.writeLong(message.offset());
            out.writeInt(message.value().length);
            out.write(message.value());
        }
        return ByteBuffer.wrap(bytes.toByteArray());
    }

    /**
     * Encode a metadata response: the live brokers, then every topic with its partitions
     */
    public static ByteBuffer encodeMetadataResponse(Collection<BrokerInfo> brokers,
                                                    Map<String, List<PartitionMetadata>> topics) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeByte(METADATA_RESPONSE);

        out.writeInt(brokers.size());
        for (BrokerInfo broker : brokers) {
            out.writeInt(broker.getId());
            writeString(out, broker.getHost());
            out.writeInt(broker.getPort());
        }

        out.writeInt(topics.size());
        for (Map.Entry<String, List<PartitionMetadata>> topic : topics.entrySet()) {
            writeString(out, topic.getKey());
            writePartitions(out, topic.getValue());
        }
        return ByteBuffer.wrap(bytes.toByteArray());
    }

    private static void writePartitions(DataOutputStream out, List<PartitionMetadata> partitions) throws IOException {
        out.writeInt(partitions.size());
        for (PartitionMetadata partition : partitions) {
            out.writeInt(partition.getId());
            out.writeInt(partition.getLeader());
            writeInts(out, partition.getReplicas());
        }
    }

    private static void writeInts(DataOutputStream out, List<Integer> values) throws IOException {
        out.writeInt(values.size());
        for (int value : values) {
            out.writeInt(value);
        }
    }

    /**
     * Encode a bare success response such as CREATE_TOPIC_RESPONSE or REPLICATE_ACK: [type][status: 0 = ok]
     */
    public static ByteBuffer encodeStatusResponse(byte responseType) {
        ByteBuffer buffer = ByteBuffer.allocate(2);
        buffer.put(responseType);
        buffer.put((byte) 0);
        return buffer.flip();
    }

    /**
     * Decode a status response; returns null on success, otherwise the error text
     */
    public static String decodeStatusResponse(ByteBuffer buffer, byte expectedType) {
        byte responseType = buffer.get();
        if (responseType == ERROR_RESPONSE) {
            return readString(buffer);
        }
        if (responseType != expectedType) {
            return "Invalid response type";
        }
        return buffer.get() == 0 ? null : "Request failed";
    }

    /**
     * Encode a producer request
     */
    public static ByteBuffer encodeProduceRequest(String topic, int partition, byte[] message) {
        ByteBuffer buffer = ByteBuffer.allocate(11 + topic.length() + message.length);
        buffer.put(PRODUCE);
        buffer.putShort((short) topic.length());
        buffer.put(topic.getBytes());
        buffer.putInt(partition);
        buffer.putInt(message.length);
        buffer.put(message);
        buffer.flip();
        return buffer;
    }

    /**
     * Encode a fetch request
     */
    public static ByteBuffer encodeFetchRequest(String topic, int partition, long offset, int maxBytes) {
        ByteBuffer buffer = ByteBuffer.allocate(19 + topic.length());
        buffer.put(FETCH);
        buffer.putShort((short) topic.length());
        buffer.put(topic.getBytes());
        buffer.putInt(partition);
        buffer.putLong(offset);
        buffer.putInt(maxBytes);
        buffer.flip();
        return buffer;
    }

    /**
     * Encode a metadata request
     */
    public static ByteBuffer encodeMetadataRequest() {
        ByteBuffer buffer = ByteBuffer.allocate(1);
        buffer.put(METADATA);
        buffer.flip();
        return buffer;
    }

    /**
     * Encode a create topic request
     */
    public static ByteBuffer encodeCreateTopicRequest(String topic, int numPartitions, short replicationFactor) {
        ByteBuffer buffer = ByteBuffer.allocate(9 + topic.length());
        buffer.put(CREATE_TOPIC);
        buffer.putShort((short) topic.length());
        buffer.put(topic.getBytes());
        buffer.putInt(numPartitions);
        buffer.putShort(replicationFactor);
        buffer.flip();
        return buffer;
    }

    /**
     * Encode a replication request
     */
    public static ByteBuffer encodeReplicateRequest(String topic, int partition, long offset, byte[] message) {
        ByteBuffer buffer = ByteBuffer.allocate(19 + topic.length() + message.length); // 1 type + 2 topic length + 4 partition + 8 offset + 4 size
        buffer.put(REPLICATE);
        buffer.putShort((short) topic.length());
        buffer.put(topic.getBytes());
        buffer.putInt(partition);
        buffer.putLong(offset);
        buffer.putInt(message.length);
        buffer.put(message);
        buffer.flip();
        return buffer;
    }

    /**
     * Encode a topic notification
     */
    public static ByteBuffer encodeTopicNotification(String topic) {
        ByteBuffer buffer = ByteBuffer.allocate(3 + topic.length());
        buffer.put(TOPIC_NOTIFICATION);
        buffer.putShort((short) topic.length());
        buffer.put(topic.getBytes());
        buffer.flip();
        return buffer;
    }

    /**
     * Decode a produce response
     */
    public static ProduceResult decodeProduceResponse(ByteBuffer buffer) {
        byte responseType = buffer.get();
        if (responseType != PRODUCE_RESPONSE) {
            if (responseType == ERROR_RESPONSE) {
                short errorLength = buffer.getShort();
                byte[] errorBytes = new byte[errorLength];
                buffer.get(errorBytes);
                String error = new String(errorBytes);
                return new ProduceResult(-1, error);
            }
            return new ProduceResult(-1, "Invalid response type");
        }

        long offset = buffer.getLong();
        byte status = buffer.get();

        return new ProduceResult(offset, status == 0 ? null : "Produce failed");
    }

    /**
     * Decode a fetch response
     */
    public static FetchResult decodeFetchResponse(ByteBuffer buffer) {
        byte responseType = buffer.get();
        if (responseType != FETCH_RESPONSE) {
            if (responseType == ERROR_RESPONSE) {
                short errorLength = buffer.getShort();
                byte[] errorBytes = new byte[errorLength];
                buffer.get(errorBytes);
                String error = new String(errorBytes);
                return new FetchResult(new byte[0][], error);
            }
            return new FetchResult(new byte[0][], "Invalid response type");
        }

        int messageCount = buffer.getInt();
        byte[][] messages = new byte[messageCount][]; //returns array message of byte arrays

        for (int i = 0; i < messageCount; i++) {
            long offset = buffer.getLong(); // kip offset
            int messageSize = buffer.getInt();
            messages[i] = new byte[messageSize];
            buffer.get(messages[i]);
        }

        return new FetchResult(messages, null);
    }

    /**
     * Decode metadata response
     */
    public static MetadataResult decodeMetadataResponse(ByteBuffer buffer) {
        byte responseType = buffer.get();
        if (responseType != METADATA_RESPONSE) {
            if (responseType == ERROR_RESPONSE) {
                short errorLength = buffer.getShort();
                byte[] errorBytes = new byte[errorLength];
                buffer.get(errorBytes);
                String error = new String(errorBytes);
                return new MetadataResult(new ArrayList<>(), new ArrayList<>(), error);
            }
            return new MetadataResult(new ArrayList<>(), new ArrayList<>(), "Invalid response type");
        }

        // Parse broker info
        int brokerCount = buffer.getInt();
        List<BrokerInfo> brokers = new ArrayList<>();

        for (int i = 0; i < brokerCount; i++) {
            int brokerId = buffer.getInt();
            short hostLength = buffer.getShort();
            byte[] hostBytes = new byte[hostLength];
            buffer.get(hostBytes);
            String host = new String(hostBytes);
            int port = buffer.getInt();

            brokers.add(new BrokerInfo(brokerId, host, port));
        }

        // Parse topic metadata
        int topicCount = buffer.getInt();
        List<TopicMetadata> topics = new ArrayList<>();

        for (int i = 0; i < topicCount; i++) {
            short topicLength = buffer.getShort();
            byte[] topicBytes = new byte[topicLength];
            buffer.get(topicBytes);
            String topicName = new String(topicBytes);

            int partitionCount = buffer.getInt();
            List<PartitionMetadata> partitions = new ArrayList<>();

            for (int j = 0; j < partitionCount; j++) {
                int partitionId = buffer.getInt();
                int leaderId = buffer.getInt();

                int replicas = buffer.getInt();
                List<Integer> replicaIds = new ArrayList<>();

                for (int k = 0; k < replicas; k++) {
                    replicaIds.add(buffer.getInt());
                }

                partitions.add(new PartitionMetadata(partitionId, leaderId, replicaIds));
            }

            topics.add(new TopicMetadata(topicName, partitions));
        }

        return new MetadataResult(brokers, topics, null);
    }

    /**
     * Result class for produce operations
     */
    public static class ProduceResult {
        private final long offset;
        private final String error;

        public ProduceResult(long offset, String error) {
            this.offset = offset;
            this.error = error;
        }

        public long getOffset() {
            return offset;
        }

        public String getError() {
            return error;
        }

        public boolean isSuccess() {
            return error == null;
        }
    }

    /**
     * Result class for fetch operations
     */
    public static class FetchResult {
        private final byte[][] messages;
        private final String error;

        public FetchResult(byte[][] messages, String error) {
            this.messages = messages;
            this.error = error;
        }

        public byte[][] getMessages() {
            return messages;
        }

        public int getMessageCount() {
            return messages.length;
        }

        public String getError() {
            return error;
        }

        public boolean isSuccess() {
            return error == null;
        }
    }

    /**
     * Result class for metadata operations
     */
    public static class MetadataResult {
        private final List<BrokerInfo> brokers;
        private final List<TopicMetadata> topics;
        private final String error;

        public MetadataResult(List<BrokerInfo> brokers, List<TopicMetadata> topics, String error) {
            this.brokers = brokers;
            this.topics = topics;
            this.error = error;
        }

        public List<BrokerInfo> getBrokers() {
            return brokers;
        }

        public List<TopicMetadata> getTopics() {
            return topics;
        }

        public String getError() {
            return error;
        }

        public boolean isSuccess() {
            return error == null;
        }
    }

    /**
     * Topic metadata class
     */
    public static class TopicMetadata {
        private final String name;
        private final List<PartitionMetadata> partitions;

        public TopicMetadata(String name, List<PartitionMetadata> partitions) {
            this.name = name;
            this.partitions = partitions;
        }

        public String getName() {
            return name;
        }

        public List<PartitionMetadata> getPartitions() {
            return partitions;
        }
    }

    /**
     * Partition metadata class
     */
    public static class PartitionMetadata {
        private final int id;
        private final int leader;
        private final List<Integer> replicas;

        public PartitionMetadata(int id, int leader, List<Integer> replicas) {
            this.id = id;
            this.leader = leader;
            this.replicas = replicas;
        }

        public int getId() {
            return id;
        }

        public int getLeader() {
            return leader;
        }

        public List<Integer> getReplicas() {
            return replicas;
        }
    }
}

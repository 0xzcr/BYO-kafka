package com.simplekafka.client;

import java.io.Closeable;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import com.simplekafka.broker.BrokerInfo;
import com.simplekafka.broker.Protocol;
import com.simplekafka.broker.Protocol.MetadataResult;
import com.simplekafka.broker.Protocol.PartitionMetadata;
import com.simplekafka.broker.Protocol.TopicMetadata;

/**
 * What producers and consumers share: cluster metadata (who leads which partition)
 * and one connection per broker.
 */
public class SimpleKafkaClient implements Closeable {
    private final List<InetSocketAddress> bootstrap = new ArrayList<>();
    private final Map<Integer, SocketChannel> links = new HashMap<>();
    private MetadataResult metadata;

    /**
     * @param bootstrapServers comma-separated "host:port" list; any live broker will do
     */
    public SimpleKafkaClient(String bootstrapServers) {
        for (String server : bootstrapServers.split(",")) {
            String[] parts = server.trim().split(":");
            bootstrap.add(InetSocketAddress.createUnresolved(parts[0], Integer.parseInt(parts[1]))); // resolved on each connect
        }
    }

    /**
     * Ask the first broker that answers for the current brokers and partition leaders
     */
    public synchronized MetadataResult refreshMetadata() throws IOException {
        IOException lastFailure = new IOException("no bootstrap servers");
        for (InetSocketAddress address : bootstrap) {
            try (SocketChannel channel = Protocol.connect(address.getHostString(), address.getPort())) {
                Protocol.writeFrame(channel, Protocol.encodeMetadataRequest());
                MetadataResult result = Protocol.decodeMetadataResponse(Protocol.readFrame(channel));
                if (result.isSuccess()) {
                    metadata = result;
                    return result;
                }
                lastFailure = new IOException(result.getError());
            } catch (IOException e) {
                lastFailure = e; // that broker is down; try the next one
            }
        }
        throw lastFailure;
    }

    public synchronized void createTopic(String topic, int partitions, short replicationFactor) throws IOException {
        IOException lastFailure = new IOException("no bootstrap servers");
        for (InetSocketAddress address : bootstrap) {
            try (SocketChannel channel = Protocol.connect(address.getHostString(), address.getPort())) {
                Protocol.writeFrame(channel, Protocol.encodeCreateTopicRequest(topic, partitions, replicationFactor));
                String error = Protocol.decodeStatusResponse(Protocol.readFrame(channel), Protocol.CREATE_TOPIC_RESPONSE);
                if (error != null) {
                    throw new IllegalStateException(error);
                }
                return;
            } catch (IOException e) {
                lastFailure = e;
            }
        }
        throw lastFailure;
    }

    public synchronized boolean topicExists(String topic) throws IOException {
        return findTopic(refreshMetadata(), topic) != null;
    }

    /**
     * The current leader of a partition, from cached metadata (fetched on first use)
     */
    public synchronized PartitionMetadata partition(String topic, int partitionId) throws IOException {
        if (metadata == null) {
            refreshMetadata();
        }
        TopicMetadata found = findTopic(metadata, topic);
        if (found == null || partitionId >= found.getPartitions().size()) {
            throw new IOException("unknown partition " + topic + "-" + partitionId);
        }
        return found.getPartitions().get(partitionId);
    }

    private static TopicMetadata findTopic(MetadataResult result, String topic) {
        for (TopicMetadata candidate : result.getTopics()) {
            if (candidate.getName().equals(topic)) {
                return candidate;
            }
        }
        return null;
    }

    /**
     * Send a request to the leader of a partition and return its framed response.
     * On a network error the connection is dropped, so the next call reconnects.
     */
    public synchronized ByteBuffer sendToLeader(String topic, int partitionId, ByteBuffer request) throws IOException {
        int leader = partition(topic, partitionId).getLeader();
        SocketChannel link = link(leader);
        try {
            Protocol.writeFrame(link, request);
            return Protocol.readFrame(link);
        } catch (IOException e) {
            link.close();
            links.remove(leader);
            throw e;
        }
    }

    private SocketChannel link(int brokerId) throws IOException {
        SocketChannel link = links.get(brokerId);
        if (link != null && link.isOpen()) {
            return link;
        }
        BrokerInfo broker = broker(brokerId);
        link = Protocol.connect(broker.getHost(), broker.getPort());
        links.put(brokerId, link);
        return link;
    }

    private BrokerInfo broker(int brokerId) throws IOException {
        for (BrokerInfo broker : metadata.getBrokers()) {
            if (broker.getId() == brokerId) {
                return broker;
            }
        }
        throw new IOException("broker " + brokerId + " is not live");
    }

    @Override
    public synchronized void close() throws IOException {
        for (SocketChannel link : links.values()) {
            link.close();
        }
        links.clear();
    }
}

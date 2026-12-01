package com.simplekafka.broker;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.simplekafka.broker.Protocol.MetadataResult;
import com.simplekafka.broker.Protocol.PartitionMetadata;

/** Every broker-side encoder must produce exactly what the matching client-side decoder reads. */
class ProtocolTest {

    @Test
    void produceResponseRoundTrips() {
        Protocol.ProduceResult result = Protocol.decodeProduceResponse(Protocol.encodeProduceResponse(42));
        assertEquals(42, result.getOffset());
        assertNull(result.getError());
    }

    @Test
    void fetchResponseRoundTrips() throws IOException {
        List<Message> messages = List.of(
                new Message(7, "x".getBytes(StandardCharsets.UTF_8)),
                new Message(8, "yz".getBytes(StandardCharsets.UTF_8)));
        Protocol.FetchResult result = Protocol.decodeFetchResponse(Protocol.encodeFetchResponse(messages));
        assertEquals(2, result.getMessageCount());
        assertArrayEquals("yz".getBytes(StandardCharsets.UTF_8), result.getMessages()[1]);
    }

    @Test
    void metadataResponseRoundTrips() throws IOException {
        List<BrokerInfo> brokers = List.of(new BrokerInfo(1, "broker1", 9091), new BrokerInfo(2, "broker2", 9092));
        Map<String, List<PartitionMetadata>> topics = Map.of("orders", List.of(
                new PartitionMetadata(0, 1, List.of(1, 2)),
                new PartitionMetadata(1, 2, List.of(2, 1))));

        MetadataResult result = Protocol.decodeMetadataResponse(Protocol.encodeMetadataResponse(brokers, topics));
        assertEquals(brokers, result.getBrokers());
        assertEquals("orders", result.getTopics().get(0).getName());
        assertEquals(2, result.getTopics().get(0).getPartitions().get(1).getLeader());
        assertEquals(List.of(2, 1), result.getTopics().get(0).getPartitions().get(1).getReplicas());
    }

    @Test
    void errorsSurviveTheTripWithMultiByteCharacters() {
        String message = "NOT_LEADER: broker 2 leads orders-0 ✓";
        assertEquals(message, Protocol.decodeStatusResponse(Protocol.encodeError(message), Protocol.REPLICATE_ACK));
        assertEquals(message, Protocol.decodeProduceResponse(Protocol.encodeError(message)).getError());
    }

    @Test
    void replicateRequestHoldsEveryField() {
        java.nio.ByteBuffer request = Protocol.encodeReplicateRequest("orders", 2, 99L, "hi".getBytes(StandardCharsets.UTF_8));
        assertEquals(Protocol.REPLICATE, request.get());
        assertEquals("orders", Protocol.readString(request));
        assertEquals(2, request.getInt());
        assertEquals(99L, request.getLong());
        assertEquals(2, request.getInt());
    }

    @Test
    void statusResponseMeansSuccess() {
        assertNull(Protocol.decodeStatusResponse(
                Protocol.encodeStatusResponse(Protocol.CREATE_TOPIC_RESPONSE), Protocol.CREATE_TOPIC_RESPONSE));
    }
}

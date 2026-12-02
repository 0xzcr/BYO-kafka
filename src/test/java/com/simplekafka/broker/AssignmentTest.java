package com.simplekafka.broker;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;

import org.junit.jupiter.api.Test;

import com.simplekafka.broker.Protocol.PartitionMetadata;

class AssignmentTest {

    @Test
    void leadersAreSpreadAcrossBrokers() {
        List<PartitionMetadata> partitions = Assignment.spread(3, 2, List.of(1, 2, 3));
        assertEquals(List.of(1, 2), partitions.get(0).getReplicas());
        assertEquals(List.of(2, 3), partitions.get(1).getReplicas());
        assertEquals(List.of(3, 1), partitions.get(2).getReplicas());
        assertEquals(3, partitions.get(2).getLeader());
    }

    @Test
    void serializeAndParseAreInverses() {
        List<PartitionMetadata> partitions = Assignment.spread(4, 3, List.of(1, 2, 3));
        String data = Assignment.serialize(partitions);
        assertEquals(data, Assignment.serialize(Assignment.parse(data)));
        assertEquals("0:1:1,2,3", data.split(";")[0]);
    }
}

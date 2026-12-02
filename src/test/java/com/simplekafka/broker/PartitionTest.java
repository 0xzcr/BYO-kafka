package com.simplekafka.broker;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PartitionTest {

    @TempDir
    Path dir;

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    void appendsGetConsecutiveOffsetsAndReadBack() throws IOException {
        Partition log = new Partition(dir.resolve("t-0.log"));
        assertEquals(0, log.append(bytes("a")));
        assertEquals(1, log.append(bytes("b")));
        assertEquals(2, log.append(bytes("c")));

        List<Message> fromOne = log.read(1, 1024);
        assertEquals(2, fromOne.size());
        assertEquals(1, fromOne.get(0).offset());
        assertArrayEquals(bytes("c"), fromOne.get(1).value());
    }

    @Test
    void maxBytesLimitsTheBatchButNeverToZero() throws IOException {
        Partition log = new Partition(dir.resolve("t-0.log"));
        log.append(bytes("0123456789"));
        log.append(bytes("0123456789"));
        assertEquals(1, log.read(0, 15).size());
        assertEquals(1, log.read(0, 1).size()); // one oversized message still comes back
    }

    @Test
    void reopeningRebuildsTheIndex() throws IOException {
        Path path = dir.resolve("t-0.log");
        Partition first = new Partition(path);
        first.append(bytes("kept"));
        first.append(bytes("also kept"));
        first.close();

        Partition reopened = new Partition(path);
        assertEquals(2, reopened.nextOffset());
        assertArrayEquals(bytes("also kept"), reopened.read(1, 1024).get(0).value());
    }

    @Test
    void aTornRecordAtTheEndIsDropped() throws IOException {
        Path path = dir.resolve("t-0.log");
        Partition log = new Partition(path);
        log.append(bytes("complete"));
        log.close();
        try (RandomAccessFile file = new RandomAccessFile(path.toFile(), "rw")) {
            file.seek(file.length());
            file.writeLong(1);
            file.writeInt(100); // header promises 100 bytes, then the "crash"
            file.write(bytes("par"));
        }

        Partition reopened = new Partition(path);
        assertEquals(1, reopened.nextOffset());
        assertEquals(1, reopened.append(bytes("next"))); // new writes continue cleanly after it
    }

    @Test
    void followerAppendsAreIdempotentAndRejectGaps() throws IOException {
        Partition log = new Partition(dir.resolve("t-0.log"));
        log.appendAt(0, bytes("a"));
        log.appendAt(0, bytes("a")); // a retried replication changes nothing
        assertEquals(1, log.nextOffset());
        assertThrows(IOException.class, () -> log.appendAt(5, bytes("too far")));
    }
}

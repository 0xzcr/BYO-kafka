package com.simplekafka.broker;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * One partition's append-only log on disk.
 *
 * The file is a sequence of records, each laid out as
 *     [offset: 8 bytes][size: 4 bytes][value: size bytes]
 * and an in-memory index maps every offset to the byte position where its record starts.
 * The index is rebuilt by scanning the file when the partition is opened, so a restarted
 * broker keeps everything it had stored.
 *
 * shortcut: one file per partition and no fsync per write; a production log would roll
 * segments (to delete old data) and flush on a policy. Upgrade when retention or crash
 * durability matter.
 */
public class Partition {
    private static final int HEADER_BYTES = 12; // offset (8) + size (4)

    private final RandomAccessFile file;
    private final List<Long> positions = new ArrayList<>(); // positions.get(offset) = where that record starts

    public Partition(Path path) throws IOException {
        Files.createDirectories(path.getParent());
        this.file = new RandomAccessFile(path.toFile(), "rw");
        rebuildIndex();
    }

    /**
     * Scan the file once to rebuild the index.
     * A record cut short by a crash mid-write is dropped, and the file is truncated before it.
     */
    private void rebuildIndex() throws IOException {
        long position = 0;
        long length = file.length();
        while (position + HEADER_BYTES <= length) {
            file.seek(position);
            long offset = file.readLong();
            int size = file.readInt();
            boolean complete = position + HEADER_BYTES + size <= length;
            boolean inOrder = offset == positions.size();
            if (!complete || !inOrder) {
                break;
            }
            positions.add(position);
            position += HEADER_BYTES + size;
        }
        file.setLength(position);
    }

    /**
     * The offset the next appended message will get (also the number of messages stored)
     */
    public synchronized long nextOffset() {
        return positions.size();
    }

    /**
     * Leader path: append a message and return the offset it was given
     */
    public synchronized long append(byte[] value) throws IOException {
        long offset = positions.size();
        write(offset, value);
        return offset;
    }

    /**
     * Follower path: store a message at the offset the leader chose.
     * An offset that is already stored is ignored, so a retried replication is harmless.
     */
    public synchronized void appendAt(long offset, byte[] value) throws IOException {
        if (offset < positions.size()) {
            return;
        }
        if (offset > positions.size()) {
            throw new IOException("gap: next offset is " + positions.size() + ", got " + offset);
        }
        write(offset, value);
    }

    private void write(long offset, byte[] value) throws IOException {
        // one write call per record, so a crash leaves at most one torn record at the end
        ByteBuffer record = ByteBuffer.allocate(HEADER_BYTES + value.length);
        record.putLong(offset);
        record.putInt(value.length);
        record.put(value);

        long position = file.length();
        file.seek(position);
        file.write(record.array());
        positions.add(position);
    }

    /**
     * Messages from `offset` onward, stopping before their total size would exceed maxBytes.
     * At least one message is returned when one exists, so a large message can't stall a reader.
     */
    public synchronized List<Message> read(long offset, int maxBytes) throws IOException {
        if (offset < 0) {
            throw new IOException("negative offset " + offset);
        }
        List<Message> messages = new ArrayList<>();
        int totalBytes = 0;
        for (long next = offset; next < positions.size(); next++) {
            file.seek(positions.get((int) next) + 8); // skip the stored offset; we already know it
            int size = file.readInt();
            if (!messages.isEmpty() && totalBytes + size > maxBytes) {
                break;
            }
            byte[] value = new byte[size];
            file.readFully(value);
            messages.add(new Message(next, value));
            totalBytes += size;
        }
        return messages;
    }

    public synchronized void close() throws IOException {
        file.close();
    }
}

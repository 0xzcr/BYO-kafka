package com.simplekafka.broker;

/**
 * One stored message: its offset in the partition and its bytes.
 */
public record Message(long offset, byte[] value) {
}

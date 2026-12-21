/**
 * This file is part of https://github.com/forcedotcom/datacloud-jdbc which is released under the
 * Apache 2.0 license. See https://github.com/forcedotcom/datacloud-jdbc/blob/main/LICENSE.txt
 */
package com.salesforce.datacloud.jdbc.util;

import static org.assertj.core.api.Assertions.assertThat;

import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.junit.jupiter.api.Test;

/**
 * Smoke test that Arrow can allocate direct memory. The allocator is {@code arrow-memory-unsafe} rather than
 * {@code arrow-memory-netty}, which fails on Java 25+ with Netty 4.2 (see PR #224).
 */
class ArrowAllocatorTest {
    @Test
    void allocatesDirectMemory() {
        try (BufferAllocator allocator = new RootAllocator();
                ArrowBuf buf = allocator.buffer(1024)) {
            assertThat(buf.capacity()).isEqualTo(1024);
            assertThat(allocator.getAllocatedMemory()).isGreaterThanOrEqualTo(1024);
        }
    }
}

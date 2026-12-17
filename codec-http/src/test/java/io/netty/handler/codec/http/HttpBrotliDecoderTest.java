/*
 * Copyright 2026 The Netty Project
 *
 * The Netty Project licenses this file to you under the Apache License,
 * version 2.0 (the "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at:
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations
 * under the License.
 */
package io.netty.handler.codec.http;

import com.aayushatharva.brotli4j.encoder.BrotliOutputStream;
import com.aayushatharva.brotli4j.encoder.Encoder;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.compression.Brotli;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.ByteArrayOutputStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Tests of {@link HttpBrotliDecoder}, ported from netty-codec's {@code BrotliDecoderTest} (a6a7525) and the
 * Brotli leg of {@code AbstractIntegrationTest.testHugeDecompress} (34894ac).
 */
public class HttpBrotliDecoderTest {

    private EmbeddedChannel channel;

    @BeforeAll
    static void requireBrotli() {
        assumeTrue(Brotli.isAvailable(), "brotli4j native library is not available");
    }

    @BeforeEach
    public void initChannel() {
        channel = new EmbeddedChannel(new HttpBrotliDecoder());
    }

    @AfterEach
    public void destroyChannel() {
        channel.finishAndReleaseAll();
    }

    @ParameterizedTest
    @CsvSource({
            "524288, 18, 1000000",
            "524288, 18, 1",
            "100000, 10, 1000000",
            "100000, 10, 1",
            "1048576, 10, 1000000",
            "1048576, 10, 3",
    })
    public void testDecompressionOfHighlyCompressibleData(int length, int window, int chunkSize) throws Exception {
        // a long run of zeros compresses to a few bytes, and the decoder has to produce many windows of output
        // after all input was consumed
        byte[] compressed = Encoder.compress(new byte[length], new Encoder.Parameters().setWindow(window));

        long decompressedLength = 0;
        for (int i = 0; i < compressed.length; i += chunkSize) {
            int n = Math.min(chunkSize, compressed.length - i);
            channel.writeInbound(channel.alloc().buffer(n).writeBytes(compressed, i, n));
            decompressedLength += readZeros(channel);
        }
        assertFalse(channel.finish());
        assertEquals(length, decompressedLength);
    }

    @Test
    public void testDecompressionOfTruncatedHighlyCompressibleData() throws Exception {
        byte[] compressed = Encoder.compress(new byte[1048576], new Encoder.Parameters().setWindow(10));

        channel.writeInbound(Unpooled.wrappedBuffer(compressed, 0, compressed.length - 1));
        assertTrue(readZeros(channel) < 1048576);
    }

    @Test
    public void testHugeDecompress() throws Exception {
        int chunkSize = 1024 * 1024;
        int numberOfChunks = 256;
        int memoryLimit = chunkSize * 128;

        // One unflushed brotli stream, so its expansion ratio is not capped by per-buffer flushes.
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        BrotliOutputStream brotli = new BrotliOutputStream(bytes);
        byte[] zeros = new byte[chunkSize];
        for (int i = 0; i < numberOfChunks; i++) {
            brotli.write(zeros);
        }
        brotli.close();

        PooledByteBufAllocator allocator = new PooledByteBufAllocator(false);

        HugeDecompressIncomingHandler endHandler = new HugeDecompressIncomingHandler(memoryLimit);
        EmbeddedChannel decompressChannel = new EmbeddedChannel(new HttpBrotliDecoder(), endHandler);
        decompressChannel.config().setAllocator(allocator);
        decompressChannel.writeInbound(Unpooled.wrappedBuffer(bytes.toByteArray()));
        decompressChannel.finishAndReleaseAll();
        assertEquals((long) chunkSize * numberOfChunks, endHandler.total);
    }

    private static long readZeros(EmbeddedChannel channel) {
        long n = 0;
        ByteBuf msg;
        while ((msg = channel.readInbound()) != null) {
            try {
                for (int i = msg.readerIndex(); i < msg.writerIndex(); i++) {
                    assertEquals(0, msg.getByte(i));
                }
                n += msg.readableBytes();
            } finally {
                msg.release();
            }
        }
        return n;
    }

    private static final class HugeDecompressIncomingHandler extends ChannelInboundHandlerAdapter {
        final int memoryLimit;
        long total;

        HugeDecompressIncomingHandler(int memoryLimit) {
            this.memoryLimit = memoryLimit;
        }

        @Override
        public void channelRead(ChannelHandlerContext ctx, Object msg) {
            ByteBuf buf = (ByteBuf) msg;
            total += buf.readableBytes();
            try {
                PooledByteBufAllocator allocator = (PooledByteBufAllocator) ctx.alloc();
                assertTrue(allocator.metric().usedHeapMemory() < memoryLimit);
                assertTrue(allocator.metric().usedDirectMemory() < memoryLimit);
            } finally {
                buf.release();
            }
        }
    }
}

package com.netty.common.mux;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.util.ReferenceCounted;

import java.nio.charset.StandardCharsets;
import java.util.Map;

/**
 * WebSocket多路复用帧。
 * 二进制帧内容格式: [type 1B][streamId 4B][payload]，
 * 一条WebSocket连接上通过streamId区分多条隧道。
 */
public final class MuxFrame implements ReferenceCounted {

    /** 打开一条隧道, payload为 HttpRequestDTO 的JSON */
    public static final byte TYPE_OPEN = 1;
    /** 目标连接建立成功 */
    public static final byte TYPE_ACK = 2;
    /** 隧道数据 */
    public static final byte TYPE_DATA = 3;
    /** 正常关闭 */
    public static final byte TYPE_CLOSE = 4;
    /** 异常中止, payload为原因文本 */
    public static final byte TYPE_RESET = 5;

    public static final int HEADER_LENGTH = 5;

    /** 单条DATA帧最大负载, 避免单帧过大影响多路复用公平性 */
    public static final int MAX_DATA_CHUNK = 64 * 1024;

    private final byte type;
    private final int streamId;
    private final ByteBuf payload;

    private MuxFrame(byte type, int streamId, ByteBuf payload) {
        this.type = type;
        this.streamId = streamId;
        this.payload = payload;
    }

    public static MuxFrame open(int streamId, String json) {
        return new MuxFrame(TYPE_OPEN, streamId, Unpooled.copiedBuffer(json, StandardCharsets.UTF_8));
    }

    public static MuxFrame ack(int streamId) {
        return new MuxFrame(TYPE_ACK, streamId, Unpooled.EMPTY_BUFFER);
    }

    /**
     * 数据帧, payload所有权转移给帧对象, 帧释放时一同释放
     */
    public static MuxFrame data(int streamId, ByteBuf payload) {
        return new MuxFrame(TYPE_DATA, streamId, payload);
    }

    public static MuxFrame close(int streamId) {
        return new MuxFrame(TYPE_CLOSE, streamId, Unpooled.EMPTY_BUFFER);
    }

    public static MuxFrame reset(int streamId, String reason) {
        ByteBuf payload = reason == null ? Unpooled.EMPTY_BUFFER
                : Unpooled.copiedBuffer(reason, StandardCharsets.UTF_8);
        return new MuxFrame(TYPE_RESET, streamId, payload);
    }

    /**
     * 从WebSocket二进制帧内容解析，payload为retained slice，调用方负责释放
     */
    public static MuxFrame decode(ByteBuf content) {
        if (content.readableBytes() < HEADER_LENGTH) {
            return null;
        }
        byte type = content.readByte();
        int streamId = content.readInt();
        ByteBuf payload = content.readRetainedSlice(content.readableBytes());
        return new MuxFrame(type, streamId, payload);
    }

    /**
     * 编码为WebSocket二进制帧内容
     */
    public ByteBuf encode(ByteBufAllocator alloc) {
        ByteBuf buf = alloc.buffer(HEADER_LENGTH + payload.readableBytes());
        buf.writeByte(type);
        buf.writeInt(streamId);
        buf.writeBytes(payload, payload.readerIndex(), payload.readableBytes());
        return buf;
    }

    /**
     * 将完整HTTP响应序列化为原始字节(状态行+响应头+响应体)，用于多路复用数据帧透传
     */
    public static ByteBuf serializeFullHttpResponse(FullHttpResponse response) {
        StringBuilder head = new StringBuilder(256);
        head.append(response.protocolVersion().text())
                .append(' ')
                .append(response.status().toString())
                .append("\r\n");
        for (Map.Entry<String, String> header : response.headers()) {
            head.append(header.getKey()).append(": ").append(header.getValue()).append("\r\n");
        }
        head.append("\r\n");
        ByteBuf buf = Unpooled.buffer(head.length() + response.content().readableBytes());
        buf.writeCharSequence(head, StandardCharsets.UTF_8);
        ByteBuf content = response.content();
        buf.writeBytes(content, content.readerIndex(), content.readableBytes());
        return buf;
    }

    public byte getType() {
        return type;
    }

    public int getStreamId() {
        return streamId;
    }

    public ByteBuf getPayload() {
        return payload;
    }

    @Override
    public int refCnt() {
        return payload.refCnt();
    }

    @Override
    public MuxFrame retain() {
        payload.retain();
        return this;
    }

    @Override
    public MuxFrame retain(int increment) {
        payload.retain(increment);
        return this;
    }

    @Override
    public MuxFrame touch() {
        payload.touch();
        return this;
    }

    @Override
    public MuxFrame touch(Object hint) {
        payload.touch(hint);
        return this;
    }

    @Override
    public boolean release() {
        return payload.release();
    }

    @Override
    public boolean release(int decrement) {
        return payload.release(decrement);
    }

    @Override
    public String toString() {
        return "MuxFrame{type=" + type + ", streamId=" + streamId + ", payloadLength=" + payload.readableBytes() + '}';
    }
}

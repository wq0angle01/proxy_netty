package com.netty.server.handler;

import com.alibaba.fastjson.JSON;
import com.netty.common.entity.HttpRequestDTO;
import com.netty.common.mux.MuxFrame;
import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.AdaptiveRecvByteBufAllocator;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.WriteBufferWaterMark;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpClientCodec;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.handler.codec.http.websocketx.BinaryWebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketFrame;
import lombok.extern.slf4j.Slf4j;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * WebSocket多路复用服务端处理器。
 * 一条WebSocket连接上通过streamId承载多条隧道，每条隧道对应一个目标TCP连接。
 */
@Slf4j
public class MuxWebSocketServerHandler extends SimpleChannelInboundHandler<WebSocketFrame> {

    private static final int MAX_HTTP_CONTENT_LENGTH = 16 * 1024 * 1024;
    /**
     * 每流上行积压上限(同时用于建连前的请求体缓存)。
     * 必须有界: 目标连接写不动时retain的direct buffer会持续堆积, 无上限会耗尽直接内存导致进程OOM
     */
    private static final int MAX_PENDING_BYTES = 4 * 1024 * 1024;
    private static final int CONNECT_TIMEOUT_MILLIS = 10_000;

    private final Channel wsChannel;
    private final Map<Integer, MuxTargetStream> streams = new ConcurrentHashMap<>();
    /** 目标连接建立前就被客户端取消的流 */
    private final Set<Integer> cancelledStreams = ConcurrentHashMap.newKeySet();
    /** 目标连接建立中的流 */
    private final Set<Integer> connectingStreams = ConcurrentHashMap.newKeySet();
    /** 目标连接建立前到达的上行数据(如随OPEN发来的请求体), 连接建立后按序补写 */
    private final Map<Integer, PreConnectBuffer> preConnectBuffers = new ConcurrentHashMap<>();

    public MuxWebSocketServerHandler(Channel wsChannel) {
        this.wsChannel = wsChannel;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, WebSocketFrame frame) {
        // Text/Ping/Pong/Close 由 WebSocketServerProtocolHandler 处理
        if (!(frame instanceof BinaryWebSocketFrame binaryFrame)) {
            return;
        }
        MuxFrame muxFrame = MuxFrame.decode(binaryFrame.content());
        if (muxFrame == null) {
            log.warn("收到非法多路复用帧, 长度: {}", binaryFrame.content().readableBytes());
            return;
        }
        try {
            switch (muxFrame.getType()) {
                case MuxFrame.TYPE_OPEN -> handleOpen(muxFrame);
                case MuxFrame.TYPE_DATA -> handleData(muxFrame);
                case MuxFrame.TYPE_CLOSE, MuxFrame.TYPE_RESET -> cancelStream(muxFrame.getStreamId());
                default -> log.debug("忽略未知多路复用帧类型: {}", muxFrame.getType());
            }
        } catch (Exception e) {
            log.error("处理多路复用帧异常, streamId: {}", muxFrame.getStreamId(), e);
            sendFrame(MuxFrame.reset(muxFrame.getStreamId(), "server error"));
            closeStream(muxFrame.getStreamId(), false, null);
        } finally {
            muxFrame.release();
        }
    }

    private void handleOpen(MuxFrame frame) throws Exception {
        int streamId = frame.getStreamId();
        if (streams.containsKey(streamId)) {
            log.warn("多路复用流已存在, streamId: {}", streamId);
            return;
        }
        HttpRequestDTO dto = JSON.parseObject(frame.getPayload().toString(StandardCharsets.UTF_8), HttpRequestDTO.class);
        if (dto == null || dto.getUri() == null || dto.getMethod() == null) {
            sendFrame(MuxFrame.reset(streamId, "invalid open request"));
            return;
        }
        String host;
        int port;
        if (HttpMethod.CONNECT.name().equalsIgnoreCase(dto.getMethod())) {
            // CONNECT 请求 URI 格式: host:port
            String[] urlArr = dto.getUri().split(":");
            host = urlArr[0];
            port = urlArr.length < 2 ? 80 : Integer.parseInt(urlArr[1]);
        } else {
            URI uri = new URI(dto.getUri());
            host = uri.getHost();
            port = uri.getPort() == -1 ? ("https".equalsIgnoreCase(uri.getScheme()) ? 443 : 80) : uri.getPort();
        }
        if (host == null || host.isBlank()) {
            sendFrame(MuxFrame.reset(streamId, "invalid target host"));
            return;
        }
        connectTarget(streamId, dto, host, port);
    }

    private void connectTarget(int streamId, HttpRequestDTO dto, String host, int port) {
        boolean connectMethod = HttpMethod.CONNECT.name().equalsIgnoreCase(dto.getMethod());
        connectingStreams.add(streamId);
        Bootstrap bootstrap = new Bootstrap();
        bootstrap.group(wsChannel.eventLoop())
                .channel(NioSocketChannel.class)
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, CONNECT_TIMEOUT_MILLIS)
                // 目标连接读取的是下载数据, 固定64KB读缓冲减少小帧与系统调用
                .option(ChannelOption.RCVBUF_ALLOCATOR, new AdaptiveRecvByteBufAllocator(64 * 1024, 64 * 1024, 64 * 1024))
                // 写水位放宽, 避免目标连接在不可写/可写之间高频振荡
                .option(ChannelOption.WRITE_BUFFER_WATER_MARK, new WriteBufferWaterMark(512 * 1024, 2 * 1024 * 1024))
                .handler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        if (!connectMethod) {
                            ch.pipeline().addLast(new HttpClientCodec());
                            ch.pipeline().addLast(new HttpObjectAggregator(MAX_HTTP_CONTENT_LENGTH));
                        }
                        ch.pipeline().addLast(new MuxTargetRelayHandler(MuxWebSocketServerHandler.this, streamId));
                    }
                });
        bootstrap.connect(host, port).addListener((ChannelFutureListener) future -> {
            connectingStreams.remove(streamId);
            if (!future.isSuccess()) {
                cancelledStreams.remove(streamId);
                discardPreConnect(streamId);
                log.warn("多路复用目标连接失败, streamId: {}, target: {}:{}", streamId, host, port, future.cause());
                sendFrame(MuxFrame.reset(streamId, "connect target failed"));
                return;
            }
            if (!wsChannel.isActive() || cancelledStreams.remove(streamId)) {
                // WebSocket已断开或流已取消，直接关闭目标连接
                future.channel().close();
                return;
            }
            MuxTargetStream stream = new MuxTargetStream(future.channel());
            streams.put(streamId, stream);
            if (!connectMethod) {
                // 非CONNECT请求: 把首个HTTP请求(仅请求头)写入目标连接
                future.channel().writeAndFlush(buildHttpRequest(dto));
            }
            // 随后补写目标连接建立期间缓存的请求体, 再回ACK
            flushPreConnectData(streamId, future.channel());
            sendFrame(MuxFrame.ack(streamId));
            log.debug("多路复用流建立, streamId: {}, target: {}:{}", streamId, host, port);
        });
    }

    private FullHttpRequest buildHttpRequest(HttpRequestDTO dto) {
        ByteBuf content = dto.getContent() == null ? Unpooled.EMPTY_BUFFER : Unpooled.wrappedBuffer(dto.getContent());
        FullHttpRequest request = new DefaultFullHttpRequest(
                HttpVersion.valueOf(dto.getVersion()), HttpMethod.valueOf(dto.getMethod()), dto.getUri(), content);
        if (dto.getHeaders() != null) {
            dto.getHeaders().forEach((key, value) -> request.headers().add(key, value));
        }
        return request;
    }

    private void handleData(MuxFrame frame) {
        int streamId = frame.getStreamId();
        if (!frame.getPayload().isReadable()) {
            return;
        }
        MuxTargetStream stream = streams.get(streamId);
        if (stream == null) {
            // 目标连接还在建立中: 先有界缓存, 连接建立后补写, 避免请求体被丢弃
            if (connectingStreams.contains(streamId)) {
                bufferPreConnectData(streamId, frame.getPayload());
            }
            return;
        }
        ByteBuf data = frame.getPayload().retain();
        if (!stream.deliver(data)) {
            data.release();
            log.warn("多路复用流目标写入拥塞, streamId:{}, 已缓存:{}字节, 重置该流",
                    streamId, stream.pendingBytesSnapshot());
            closeStream(streamId, true, "stream write stalled");
        }
    }

    /**
     * 缓存目标连接建立前到达的上行数据, 超出上限时重置该流
     */
    private void bufferPreConnectData(int streamId, ByteBuf payload) {
        PreConnectBuffer buffer = preConnectBuffers.computeIfAbsent(streamId, id -> new PreConnectBuffer());
        ByteBuf retained = payload.retain();
        if (buffer.add(retained)) {
            return;
        }
        retained.release();
        discardPreConnect(streamId);
        // 标记取消, 避免连接回调建立目标后又接收剩余数据
        if (connectingStreams.contains(streamId)) {
            cancelledStreams.add(streamId);
        }
        log.warn("请求体超出缓存上限, streamId:{}, 重置该流", streamId);
        sendFrame(MuxFrame.reset(streamId, "request body too large"));
    }

    /**
     * 目标连接建立后, 把缓存的上行数据按序补写给目标
     */
    private void flushPreConnectData(int streamId, Channel target) {
        PreConnectBuffer buffer = preConnectBuffers.remove(streamId);
        if (buffer != null) {
            buffer.drainTo(target);
        }
    }

    private void discardPreConnect(int streamId) {
        PreConnectBuffer buffer = preConnectBuffers.remove(streamId);
        if (buffer != null) {
            buffer.release();
        }
    }

    /**
     * 目标连接可写后，把积压的数据写入目标连接
     */
    void drainPending(int streamId) {
        MuxTargetStream stream = streams.get(streamId);
        if (stream != null) {
            stream.drain();
        }
    }

    /**
     * 目标连接收到数据，按DATA帧发回客户端
     */
    void sendData(int streamId, ByteBuf payload) {
        if (!wsChannel.isActive()) {
            payload.release();
            return;
        }
        try {
            while (payload.isReadable()) {
                int chunk = Math.min(payload.readableBytes(), MuxFrame.MAX_DATA_CHUNK);
                ByteBuf slice = payload.readRetainedSlice(chunk);
                MuxFrame data = MuxFrame.data(streamId, slice);
                try {
                    ByteBuf encoded = data.encode(wsChannel.alloc());
                    wsChannel.writeAndFlush(new BinaryWebSocketFrame(encoded));
                } finally {
                    data.release();
                }
            }
        } finally {
            payload.release();
        }
    }

    /**
     * 目标连接正常关闭
     */
    void onTargetClosed(int streamId) {
        MuxTargetStream stream = streams.remove(streamId);
        if (stream != null) {
            stream.releasePending();
            sendFrame(MuxFrame.close(streamId));
        }
    }

    /**
     * 目标连接异常
     */
    void onTargetError(int streamId, String reason) {
        MuxTargetStream stream = streams.remove(streamId);
        if (stream != null) {
            stream.releasePending();
            sendFrame(MuxFrame.reset(streamId, reason));
        }
    }

    private void closeStream(int streamId, boolean notifyClient, String reason) {
        discardPreConnect(streamId);
        MuxTargetStream stream = streams.remove(streamId);
        if (stream != null) {
            stream.closeTarget();
        }
        if (notifyClient) {
            sendFrame(reason == null ? MuxFrame.close(streamId) : MuxFrame.reset(streamId, reason));
        }
    }

    /**
     * 客户端关闭流；若目标连接还在建立中，先登记取消状态
     */
    private void cancelStream(int streamId) {
        discardPreConnect(streamId);
        MuxTargetStream stream = streams.remove(streamId);
        if (stream != null) {
            stream.closeTarget();
        } else if (connectingStreams.contains(streamId)) {
            cancelledStreams.add(streamId);
        }
    }

    private void sendFrame(MuxFrame frame) {
        try {
            if (!wsChannel.isActive()) {
                return;
            }
            ByteBuf encoded = frame.encode(wsChannel.alloc());
            wsChannel.writeAndFlush(new BinaryWebSocketFrame(encoded));
        } finally {
            frame.release();
        }
    }

    @Override
    public void channelWritabilityChanged(ChannelHandlerContext ctx) {
        // WebSocket连接拥塞时暂停所有目标连接的读取，避免内存持续堆积
        boolean writable = ctx.channel().isWritable();
        for (MuxTargetStream stream : streams.values()) {
            stream.channel().config().setAutoRead(writable);
        }
        ctx.fireChannelWritabilityChanged();
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        // WebSocket连接断开，关闭所有隧道
        for (Integer streamId : new ArrayList<>(streams.keySet())) {
            closeStream(streamId, false, null);
        }
        for (Integer streamId : new ArrayList<>(preConnectBuffers.keySet())) {
            discardPreConnect(streamId);
        }
        cancelledStreams.clear();
        connectingStreams.clear();
        ctx.fireChannelInactive();
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        log.error("多路复用处理器异常", cause);
        ctx.close();
    }

    /**
     * 目标连接建立前的上行数据缓存(有界)
     */
    private static final class PreConnectBuffer {

        private final ArrayDeque<ByteBuf> chunks = new ArrayDeque<>();
        private long bytes;

        /**
         * @return false 表示超出上限，调用方负责释放
         */
        private synchronized boolean add(ByteBuf data) {
            int size = data.readableBytes();
            if (bytes + size > MAX_PENDING_BYTES) {
                return false;
            }
            chunks.add(data);
            bytes += size;
            return true;
        }

        private void drainTo(Channel target) {
            synchronized (this) {
                ByteBuf chunk;
                while ((chunk = chunks.poll()) != null) {
                    bytes -= chunk.readableBytes();
                    target.write(chunk);
                }
            }
            target.flush();
        }

        private void release() {
            synchronized (this) {
                ByteBuf chunk;
                while ((chunk = chunks.poll()) != null) {
                    chunk.release();
                }
                bytes = 0;
            }
        }
    }

    /**
     * 一条流的服务端状态: 目标连接 + 有界待发队列
     */
    private static final class MuxTargetStream {

        private final Channel channel;
        private final ArrayDeque<ByteBuf> pending = new ArrayDeque<>();
        private long pendingBytes;

        private MuxTargetStream(Channel channel) {
            this.channel = channel;
        }

        private Channel channel() {
            return channel;
        }

        /**
         * @return false 表示数据无法接收(连接已关闭或积压超限)，调用方负责释放
         */
        private boolean deliver(ByteBuf data) {
            synchronized (this) {
                if (!channel.isActive()) {
                    return false;
                }
                if (pending.isEmpty() && channel.isWritable()) {
                    channel.writeAndFlush(data);
                    return true;
                }
                int size = data.readableBytes();
                if (pendingBytes + size > MAX_PENDING_BYTES) {
                    return false;
                }
                pending.add(data);
                pendingBytes += size;
                return true;
            }
        }

        private void drain() {
            synchronized (this) {
                while (!pending.isEmpty() && channel.isWritable()) {
                    ByteBuf buf = pending.poll();
                    pendingBytes -= buf.readableBytes();
                    channel.writeAndFlush(buf);
                }
            }
        }

        private void releasePending() {
            synchronized (this) {
                ByteBuf buf;
                while ((buf = pending.poll()) != null) {
                    buf.release();
                }
                pendingBytes = 0;
            }
        }

        private long pendingBytesSnapshot() {
            synchronized (this) {
                return pendingBytes;
            }
        }

        private void closeTarget() {
            releasePending();
            if (channel.isActive()) {
                channel.writeAndFlush(Unpooled.EMPTY_BUFFER).addListener(ChannelFutureListener.CLOSE);
            }
        }
    }
}

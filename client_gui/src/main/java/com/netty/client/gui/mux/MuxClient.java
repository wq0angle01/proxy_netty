package com.netty.client.gui.mux;

import com.alibaba.fastjson.JSON;
import com.netty.client.gui.entity.AppConfig;
import com.netty.common.entity.HttpRequestDTO;
import com.netty.common.mux.MuxFrame;
import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.AdaptiveRecvByteBufAllocator;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoop;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.channel.WriteBufferWaterMark;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.DefaultHttpHeaders;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpClientCodec;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.handler.codec.http.websocketx.BinaryWebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketClientHandshaker;
import io.netty.handler.codec.http.websocketx.WebSocketClientHandshakerFactory;
import io.netty.handler.codec.http.websocketx.WebSocketVersion;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.timeout.IdleStateHandler;
import io.netty.util.concurrent.Future;
import io.netty.util.concurrent.GenericFutureListener;
import io.netty.util.concurrent.Promise;
import lombok.extern.slf4j.Slf4j;

import java.net.URI;
import java.nio.channels.ClosedChannelException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

/**
 * WebSocket多路复用客户端。
 * 维持一条到服务端的长连WebSocket，本地每条连接映射为一个streamId，
 * 避免每个本地连接都做一次TLS+WebSocket握手。
 */
@Slf4j
public class MuxClient {

    private static final int MAX_HTTP_CONTENT_LENGTH = 16 * 1024 * 1024;
    private static final int MAX_WS_FRAME_LENGTH = 1024 * 1024;
    /**
     * 每流下行积压上限。
     * 临时取消(设为Integer.MAX_VALUE)用于验证大小限制是否影响加载速度, 实测后恢复 4MB
     */
    private static final int MAX_LOCAL_PENDING_BYTES = Integer.MAX_VALUE;
    private static final int CONNECT_TIMEOUT_MILLIS = 10_000;
    private static final String MUX_WEBSOCKET_PATH = "/websocket/mux";

    private static final byte[] CONNECT_ESTABLISHED =
            "HTTP/1.1 200 Connection Established\r\n\r\n".getBytes(StandardCharsets.US_ASCII);

    private final AppConfig appConfig;
    private final SslContext sslContext;
    private final WebSocketClientHandshaker handshaker;
    private final AtomicInteger streamIdGenerator = new AtomicInteger(1);
    private final Map<Integer, MuxLocalStream> streams = new ConcurrentHashMap<>();
    private final Object connectLock = new Object();

    private volatile Channel wsChannel;
    private volatile ChannelFuture connectFuture;
    /**
     * TCP连接成功后仍需等待WebSocket握手完成，此promise在握手完成时才成功
     */
    private volatile Promise<Channel> readyPromise;

    public MuxClient(AppConfig appConfig) throws Exception {
        this.appConfig = appConfig;
        this.sslContext = SslContextBuilder.forClient()
                .protocols("TLSv1.1", "TLSv1.2", "TLSv1.3")
                .build();
        URI uri = new URI((Boolean.TRUE.equals(appConfig.getSslRequestEnabled()) ? "wss://" : "ws://")
                + appConfig.getRemoteHost() + ":" + appConfig.getRemotePort() + MUX_WEBSOCKET_PATH);
        this.handshaker = WebSocketClientHandshakerFactory.newHandshaker(
                uri, WebSocketVersion.V13, null, false, new DefaultHttpHeaders(), MAX_WS_FRAME_LENGTH);
    }

    /**
     * 为一条本地连接打开多路复用流。
     * 首次请求(FullHttpRequest)作为OPEN帧发送，之后该连接进入透明转发。
     */
    public void openStream(MuxLocalHandler handler, ChannelHandlerContext ctx, FullHttpRequest request) {
        int streamId = streamIdGenerator.getAndIncrement();
        // OPEN帧只带请求头, 请求体走DATA帧流式发送: 否则大请求体的base64 JSON会超出单帧上限, 整条复用通道会被判协议违规
        HttpRequestDTO dto = buildRequestDto(request);
        ByteBuf body = copyBody(request);
        boolean connectMethod = request.method() == HttpMethod.CONNECT;

        Future<Channel> ready = ensureConnected(ctx.channel().eventLoop());
        ready.addListener((GenericFutureListener<Future<Channel>>) future -> {
            if (!future.isSuccess() || !isReady()) {
                body.release();
                log.error("多路复用通道连接失败, {}:{}", appConfig.getRemoteHost(), appConfig.getRemotePort(),
                        future.cause());
                ctx.writeAndFlush(new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.BAD_GATEWAY))
                        .addListener(ChannelFutureListener.CLOSE);
                return;
            }
            ctx.channel().eventLoop().execute(() -> {
                if (!ctx.channel().isActive()) {
                    // 连接建立期间本地连接已关闭
                    body.release();
                    return;
                }
                MuxLocalStream stream = new MuxLocalStream(streamId, ctx.channel(), connectMethod);
                streams.put(streamId, stream);
                // 切换本地管线为透明转发，后续收到ACK/数据可直接写回浏览器
                if (ctx.pipeline().get(HttpServerCodec.class) != null) {
                    ctx.pipeline().remove(HttpServerCodec.class);
                }
                if (ctx.pipeline().get(HttpObjectAggregator.class) != null) {
                    ctx.pipeline().remove(HttpObjectAggregator.class);
                }
                if (ctx.pipeline().context(handler) != null) {
                    ctx.pipeline().remove(handler);
                }
                if (ctx.pipeline().get(MuxLocalRelayHandler.class) == null) {
                    ctx.pipeline().addLast(new MuxLocalRelayHandler(this, streamId));
                }
                sendFrame(MuxFrame.open(streamId, JSON.toJSONString(dto)));
                // 请求体按64KB切分紧跟OPEN发送, 服务端在目标连接建立前会先有界缓存再补写
                if (body.isReadable()) {
                    sendData(streamId, body);
                } else {
                    body.release();
                }
                if (wsChannel == null || !wsChannel.isActive()) {
                    streams.remove(streamId);
                    stream.closeLocal();
                    return;
                }
                log.debug("多路复用流打开, streamId: {}, uri: {}", streamId, dto.getUri());
            });
        });
    }

    private HttpRequestDTO buildRequestDto(FullHttpRequest request) {
        Map<String, String> headers = request.headers().entries().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue, (first, second) -> first));
        // 请求体不放进OPEN帧, 由copyBody单独流式发送
        return new HttpRequestDTO(request.uri(), request.method().name(), request.protocolVersion().text(), headers, null);
    }

    /**
     * 复制请求体: FullHttpRequest处理完即被释放, 异步发送需要独立副本
     */
    private ByteBuf copyBody(FullHttpRequest request) {
        ByteBuf content = request.content();
        return content.isReadable() ? Unpooled.copiedBuffer(content) : Unpooled.EMPTY_BUFFER;
    }

    /**
     * 获取可用的多路复用通道。
     * TCP连接成功后还需等待WebSocket握手完成，因此返回的Future在握手完成后才成功。
     */
    private Future<Channel> ensureConnected(EventLoop eventLoop) {
        synchronized (connectLock) {
            if (isReady()) {
                return eventLoop.newSucceededFuture(wsChannel);
            }
            if (readyPromise != null && !readyPromise.isDone()) {
                return readyPromise;
            }
            Promise<Channel> promise = eventLoop.newPromise();
            readyPromise = promise;
            Bootstrap bootstrap = new Bootstrap();
            bootstrap.group(eventLoop)
                    .channel(NioSocketChannel.class)
                    .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, CONNECT_TIMEOUT_MILLIS)
                    // 大流量场景下默认64KB写水位会让通道频繁在可写/不可写间抖动
                    .option(ChannelOption.WRITE_BUFFER_WATER_MARK, new WriteBufferWaterMark(512 * 1024, 2 * 1024 * 1024))
                    // 固定64KB读缓冲, 减少每帧WS封装+TLS记录次数
                    .option(ChannelOption.RCVBUF_ALLOCATOR, new AdaptiveRecvByteBufAllocator(64 * 1024, 64 * 1024, 64 * 1024))
                    .handler(new ChannelInitializer<SocketChannel>() {
                        @Override
                        protected void initChannel(SocketChannel ch) throws Exception {
                            if (Boolean.TRUE.equals(appConfig.getSslRequestEnabled())) {
                                ch.pipeline().addLast(sslContext.newHandler(ch.alloc(),
                                        appConfig.getRemoteHost(), appConfig.getRemotePort()));
                            }
                            ch.pipeline().addLast(new HttpClientCodec());
                            ch.pipeline().addLast(new HttpObjectAggregator(MAX_HTTP_CONTENT_LENGTH));
                            ch.pipeline().addLast(new IdleStateHandler(60, 30, 0, TimeUnit.SECONDS));
                            ch.pipeline().addLast(new MuxClientHandler(MuxClient.this, handshaker));
                        }
                    });
            connectFuture = bootstrap.connect(appConfig.getRemoteHost(), appConfig.getRemotePort());
            connectFuture.addListener((ChannelFutureListener) future -> {
                if (!future.isSuccess()) {
                    promise.tryFailure(future.cause());
                    synchronized (connectLock) {
                        if (connectFuture == future) {
                            connectFuture = null;
                        }
                        if (readyPromise == promise) {
                            readyPromise = null;
                        }
                    }
                    return;
                }
                // 握手超时保护: TCP已连上但WebSocket握手迟迟未完成
                future.channel().eventLoop().schedule(() -> {
                    if (!promise.isDone()) {
                        promise.tryFailure(new IllegalStateException("mux websocket handshake timeout"));
                        future.channel().close();
                    }
                }, 15, TimeUnit.SECONDS);
            });
            return promise;
        }
    }

    public boolean isReady() {
        Channel channel = wsChannel;
        return channel != null && channel.isActive();
    }

    void onWsReady(Channel channel) {
        this.wsChannel = channel;
        Promise<Channel> promise = readyPromise;
        if (promise != null) {
            promise.trySuccess(channel);
        }
    }

    void onWsClosed(Channel channel) {
        if (wsChannel == channel) {
            wsChannel = null;
        }
        synchronized (connectLock) {
            if (connectFuture != null && connectFuture.channel() == channel) {
                connectFuture = null;
                Promise<Channel> promise = readyPromise;
                if (promise != null && !promise.isDone()) {
                    promise.tryFailure(new ClosedChannelException());
                }
                readyPromise = null;
            }
        }
        // WebSocket断开后所有隧道均不可恢复，直接关闭本地连接，由浏览器重试
        List<MuxLocalStream> snapshot = new ArrayList<>(streams.values());
        streams.clear();
        for (MuxLocalStream stream : snapshot) {
            stream.closeLocal();
        }
    }

    /**
     * 处理服务端下发的帧
     */
    void dispatch(MuxFrame frame) {
        MuxLocalStream stream = streams.get(frame.getStreamId());
        if (stream == null) {
            return;
        }
        switch (frame.getType()) {
            case MuxFrame.TYPE_ACK -> stream.onAck();
            case MuxFrame.TYPE_DATA -> stream.deliver(frame.getPayload().retain());
            case MuxFrame.TYPE_CLOSE, MuxFrame.TYPE_RESET -> onRemoteClose(frame.getStreamId());
            default -> log.debug("忽略未知多路复用帧类型: {}", frame.getType());
        }
    }

    private void onRemoteClose(int streamId) {
        MuxLocalStream stream = streams.remove(streamId);
        if (stream != null) {
            stream.closeLocal();
        }
    }

    /**
     * 本地连接关闭，通知服务端关闭对应目标连接
     */
    void onLocalClosed(int streamId) {
        MuxLocalStream stream = streams.remove(streamId);
        if (stream != null) {
            stream.releasePending();
            sendFrame(MuxFrame.close(streamId));
        }
    }

    private void onPendingOverflow(int streamId) {
        MuxLocalStream stream = streams.remove(streamId);
        if (stream != null) {
            log.warn("多路复用流本地写入拥塞, streamId:{}, 已缓存:{}字节, 重置该流", streamId, stream.pendingBytes);
            stream.closeLocal();
            sendFrame(MuxFrame.reset(streamId, "local too slow"));
        }
    }

    void onWsWritabilityChanged(boolean writable) {
        for (MuxLocalStream stream : streams.values()) {
            stream.localChannel.config().setAutoRead(writable);
        }
    }

    void onLocalWritabilityChanged(int streamId) {
        MuxLocalStream stream = streams.get(streamId);
        if (stream != null) {
            stream.drain();
        }
    }

    /**
     * 本地连接把字节封装为DATA帧发送
     */
    void sendData(int streamId, ByteBuf payload) {
        try {
            Channel channel = wsChannel;
            if (channel == null || !channel.isActive() || !streams.containsKey(streamId)) {
                return;
            }
            while (payload.isReadable()) {
                int chunk = Math.min(payload.readableBytes(), MuxFrame.MAX_DATA_CHUNK);
                ByteBuf slice = payload.readRetainedSlice(chunk);
                MuxFrame data = MuxFrame.data(streamId, slice);
                try {
                    ByteBuf encoded = data.encode(channel.alloc());
                    channel.writeAndFlush(new BinaryWebSocketFrame(encoded));
                } finally {
                    data.release();
                }
            }
        } finally {
            payload.release();
        }
    }

    private void sendFrame(MuxFrame frame) {
        try {
            Channel channel = wsChannel;
            if (channel == null || !channel.isActive()) {
                return;
            }
            ByteBuf encoded = frame.encode(channel.alloc());
            channel.writeAndFlush(new BinaryWebSocketFrame(encoded));
        } finally {
            frame.release();
        }
    }

    /**
     * 关闭多路复用通道及所有隧道
     */
    public void close() {
        synchronized (connectLock) {
            Promise<Channel> promise = readyPromise;
            if (promise != null && !promise.isDone()) {
                promise.tryFailure(new ClosedChannelException());
            }
            readyPromise = null;
        }
        Channel channel = wsChannel;
        if (channel != null) {
            channel.close();
        }
        List<MuxLocalStream> snapshot = new ArrayList<>(streams.values());
        streams.clear();
        for (MuxLocalStream stream : snapshot) {
            stream.closeLocal();
        }
    }

    /**
     * 一条本地连接对应的流状态: 本地channel + 有界待发队列
     */
    private final class MuxLocalStream {

        private final int streamId;
        private final Channel localChannel;
        private final boolean connectMethod;
        private final ArrayDeque<ByteBuf> pending = new ArrayDeque<>();
        private long pendingBytes;
        private boolean closed;

        private MuxLocalStream(int streamId, Channel localChannel, boolean connectMethod) {
            this.streamId = streamId;
            this.localChannel = localChannel;
            this.connectMethod = connectMethod;
        }

        /**
         * 目标连接建立成功: CONNECT请求此时才回200给浏览器
         */
        private void onAck() {
            if (connectMethod && localChannel.isActive()) {
                localChannel.writeAndFlush(Unpooled.wrappedBuffer(CONNECT_ESTABLISHED));
            }
        }

        /**
         * 服务端数据写回本地连接，本地拥塞时进入有界队列
         */
        private void deliver(ByteBuf payload) {
            synchronized (this) {
                if (closed || !localChannel.isActive()) {
                    payload.release();
                    return;
                }
                if (pending.isEmpty() && localChannel.isWritable()) {
                    localChannel.writeAndFlush(payload);
                    return;
                }
                int size = payload.readableBytes();
                if (pendingBytes + size > MAX_LOCAL_PENDING_BYTES) {
                    payload.release();
                    onPendingOverflow(streamId);
                    return;
                }
                pending.add(payload);
                pendingBytes += size;
            }
        }

        private void drain() {
            synchronized (this) {
                while (!pending.isEmpty() && localChannel.isWritable()) {
                    ByteBuf buf = pending.poll();
                    pendingBytes -= buf.readableBytes();
                    localChannel.writeAndFlush(buf);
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

        private void closeLocal() {
            synchronized (this) {
                closed = true;
                releasePending();
            }
            localChannel.close();
        }
    }
}

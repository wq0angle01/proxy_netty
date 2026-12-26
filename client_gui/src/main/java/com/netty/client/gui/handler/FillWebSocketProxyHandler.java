package com.netty.client.gui.handler;

import com.alibaba.fastjson.JSON;
import com.netty.client.gui.controller.MainController;
import com.netty.client.gui.entity.AppConfig;
import com.netty.common.entity.HttpRequestDTO;
import com.netty.common.enums.ChannelFlowEnum;
import io.netty.bootstrap.Bootstrap;
import io.netty.channel.*;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.http.*;
import io.netty.handler.codec.http.websocketx.*;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.timeout.IdleStateHandler;
import io.netty.util.ReferenceCountUtil;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

@Slf4j
public class FillWebSocketProxyHandler extends SimpleChannelInboundHandler<FullHttpRequest> {

    private static final int MAX_HTTP_CONTENT_LENGTH = 16 * 1024 * 1024;

    // 单帧上限需大于服务端聚合响应上限，避免大响应帧被解码器直接拒绝
    private static final int MAX_WS_FRAME_LENGTH = 32 * 1024 * 1024;

    private final String remoteHost;
    private final int remotePort;
    private final SslContext sslContext;
    private Channel websocketChannel; // WebSocket连接的通道
    private final AppConfig appConfig;

    /** 客户端SSL上下文与目标地址无关, 全局复用一份, 避免每条本地连接都重建SslContext(分段请求建连频密) */
    private static volatile SslContext clientSslContext;

    public FillWebSocketProxyHandler(AppConfig appConfig) throws Exception {
        this.remoteHost = appConfig.getRemoteHost();
        this.remotePort = appConfig.getRemotePort();
        this.appConfig = appConfig;
        this.sslContext = getClientSslContext();
    }

    private static SslContext getClientSslContext() throws Exception {
        SslContext context = clientSslContext;
        if (context == null) {
            synchronized (FillWebSocketProxyHandler.class) {
                context = clientSslContext;
                if (context == null) {
                    context = SslContextBuilder.forClient()
                            .protocols("TLSv1.1", "TLSv1.2", "TLSv1.3")
                            .ciphers(null)  // 默认使用所有可用的加密套件
                            .build();
                    clientSslContext = context;
                }
            }
        }
        return context;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, FullHttpRequest request) throws Exception {
        log.info("received proxy {} request: {}", request.method(), request.uri());
        MainController.appendToConsole("Received http request : " + request.uri() + "\n");
        if (websocketChannel == null || !websocketChannel.isActive()) {
            log.debug("首次进行websocket握手，加载websocket通道");
            handleConnect(ctx, request);
        } else {
            log.debug("发送数据到服务器");
            sendRequestOverWebSocket(ctx, request);
        }

    }

    WebSocketClientHandshaker handshaker;

    private void handleConnect(ChannelHandlerContext ctx, FullHttpRequest request) throws URISyntaxException {
        String wsUri;
        // 根据设置，websocket握手是否启用SSL访问
        if (appConfig.getSslRequestEnabled()) {
            wsUri = "wss://";
        } else {
            wsUri = "ws://";
        }
        URI uri = new URI(wsUri + remoteHost + ":" + remotePort + "/websocket");
        handshaker = WebSocketClientHandshakerFactory
                .newHandshaker(uri, WebSocketVersion.V13, null, false, new DefaultHttpHeaders(), MAX_WS_FRAME_LENGTH);
        WebSocketRelayHandler webSocketRelayHandler = new WebSocketRelayHandler(handshaker, ctx.channel(), ChannelFlowEnum.LOCAL_CHANNEL_FLOW);

        Bootstrap b = new Bootstrap();
        b.group(ctx.channel().eventLoop())
                .channel(NioSocketChannel.class)
                // WebSocket通道固定64KB读缓冲, 避免起播阶段大量小帧
                .option(ChannelOption.RCVBUF_ALLOCATOR, new AdaptiveRecvByteBufAllocator(64 * 1024, 64 * 1024, 64 * 1024))
                // 写水位放宽, 避免高延迟链路上频繁进入不可写状态
                .option(ChannelOption.WRITE_BUFFER_WATER_MARK, new WriteBufferWaterMark(512 * 1024, 2 * 1024 * 1024))
                .handler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        // 根据设置,是否启用SSL访问
                        if (appConfig.getSslRequestEnabled()) {
                            ch.pipeline().addLast(sslContext.newHandler(ch.alloc(), remoteHost, remotePort));
                        }
                        ch.pipeline().addLast(new HttpClientCodec());
                        ch.pipeline().addLast(new HttpObjectAggregator(MAX_HTTP_CONTENT_LENGTH));

                        // 读超时60秒，写超时30秒
                        ch.pipeline().addLast(new IdleStateHandler(60, 30, 0, TimeUnit.SECONDS));

                        ch.pipeline().addLast(webSocketRelayHandler);
                    }
                });

        FullHttpRequest requestNew = new DefaultFullHttpRequest(request.protocolVersion(), request.method(), request.uri());
        requestNew.headers().set(request.headers());

        b.connect(remoteHost, remotePort).addListener((ChannelFutureListener) future -> {
            if (future.isSuccess()) {
                websocketChannel = future.channel();
                // 本地连接断开时关闭已建立的WebSocket通道，避免握手期间本地断开后WS通道被心跳保活成为僵尸通道
                ctx.channel().closeFuture().addListener(closeFuture -> {
                    if (websocketChannel != null && websocketChannel.isActive()) {
                        websocketChannel.close();
                    }
                });
                webSocketRelayHandler.handshakeFuture().addListener((ChannelFutureListener) handshakeFuture -> {
                    if (handshakeFuture.isSuccess()) {
                        try {
                            sendRequestOverWebSocket(ctx, requestNew);
                        } finally {
                            // 请求头已复制进DTO，原始载体可以释放
                            ReferenceCountUtil.release(requestNew);
                        }
                    } else {
                        ReferenceCountUtil.release(requestNew);
                        log.error("WebSocket握手失败,{}:{}", remoteHost, remotePort);
                        MainController.appendToConsole("WebSocket握手失败 \n");
                        ctx.writeAndFlush(new DefaultFullHttpResponse(
                                HttpVersion.HTTP_1_1, HttpResponseStatus.INTERNAL_SERVER_ERROR));
                        ctx.close();
                        future.channel().close();
                    }
                });
            } else {
                ReferenceCountUtil.release(requestNew);
                log.error("WebSocket连接至代理服务器失败,{}:{}", remoteHost, remotePort);
                MainController.appendToConsole("WebSocket连接至代理服务器失败," + remoteHost + ":" + remotePort + "\n");
                ctx.writeAndFlush(new DefaultFullHttpResponse(
                        HttpVersion.HTTP_1_1, HttpResponseStatus.INTERNAL_SERVER_ERROR));
                ctx.close();
            }
        });
    }

    private void sendRequestOverWebSocket(ChannelHandlerContext ctx, FullHttpRequest request) {
        if (websocketChannel != null && websocketChannel.isActive()) {
            // 本地连接已经断开（如握手期间被关闭），不要再继续转发，直接回收WS通道
            if (!ctx.channel().isActive()) {
                websocketChannel.close();
                return;
            }
            // 发送请求到代理服务端（同名header保留首个值，避免重复key导致toMap抛异常）
            Map<String, String> headers = request.headers().entries().stream()
                    .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue, (first, second) -> first));
            byte[] byteArray = new byte[request.content().readableBytes()];
            request.content().getBytes(0, byteArray); // 从索引 0 开始读取
            HttpRequestDTO httpRequestDTO = new HttpRequestDTO(request.uri(), request.method().name(),
                    request.protocolVersion().text(), headers, byteArray);
            WebSocketFrame frame = new TextWebSocketFrame(JSON.toJSONString(httpRequestDTO));
            websocketChannel.writeAndFlush(frame).addListener(future -> {
                if (!future.isSuccess()) {
                    // 写失败时两端都要关闭，避免残留半开连接
                    ctx.close();
                    websocketChannel.close();
                }
            });

            /*
            释放该请求的全局监听的http解析器,不再解析TCP流并透明转发后续生命周期内的所有请求
            如果为加密https请求，在完成服务端代理的connect请求回写后,转为SSL隧道模式
            只作为代理桥接器使用，不会涉及到请求的操作，如解密请求或过滤请求，当然在websocket中多了一步帧转化的操作
             */
            // 注意: WS通道上的HttpClientCodec/HttpObjectAggregator由Netty的handshaker在握手完成时自动替换为WS编解码器，无需手动处理
            removeCheckHttpHandler(ctx.pipeline(), HttpServerCodec.class);
            removeCheckHttpHandler(ctx.pipeline(), HttpObjectAggregator.class);

            // 流处理器替换,不再涉及请求的操作,只透明转发请求
            removeCheckHttpHandler(ctx.pipeline(), this.getClass());
            // 添加用于透明转发的handler,不过会涉及到加密流和websocket帧的相互转换
            ctx.channel().pipeline().addLast(new WebSocketRelayHandler(handshaker, websocketChannel, ChannelFlowEnum.FUTURE_CHANNEL_FLOW));
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        if (cause instanceof IOException && cause.getMessage() != null && cause.getMessage().contains("Connection reset")) {
            log.debug("Connection was reset by the peer");
        } else {
            log.error("Error occurred in FillProxyHandler", cause);
            MainController.appendToConsole("Error occurred in FillProxyHandler \n");
        }
        ctx.close();
    }

    private void removeCheckHttpHandler(ChannelPipeline pipeline, Class<? extends ChannelHandler> clazz) {
        if (pipeline.get(clazz) != null) {
            pipeline.remove(clazz);
        }
    }
}
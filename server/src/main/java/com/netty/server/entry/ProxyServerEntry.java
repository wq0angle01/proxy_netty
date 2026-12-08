package com.netty.server.entry;

import com.beust.jcommander.internal.Maps;
import com.netty.server.config.AppConfig;
import com.netty.server.handler.AnalysisProxyHandler;
import com.netty.server.handler.AnalysisWebSocketProxyHandler;
import com.netty.server.handler.IdleCloseHandler;
import com.netty.server.handler.ProxyLoaderHandler;
import com.netty.server.provider.SslContextProvider;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.AdaptiveRecvByteBufAllocator;
import io.netty.channel.Channel;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.WriteBufferWaterMark;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.handler.codec.http.websocketx.WebSocketServerProtocolHandler;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.timeout.IdleStateHandler;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Async;
import org.springframework.scheduling.annotation.EnableAsync;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.TimeUnit;

@Slf4j
@EnableAsync
@Component
public class ProxyServerEntry {

    /**
     * 单次 HTTP 请求聚合的最大字节数，防止超大请求/恶意请求直接把堆内存打爆
     */
    private static final int MAX_HTTP_CONTENT_LENGTH = 16 * 1024 * 1024;

    @Autowired
    private AppConfig appConfig;

    @Async
    public void start(int port) throws Exception {
        EventLoopGroup bossGroup = new NioEventLoopGroup();
        EventLoopGroup workerGroup = new NioEventLoopGroup();
        // 目录文件中获取sslContextMap
        Map<String,SslContext> sslContextMap;
        if (appConfig.getSslListenerEnabled()) {
            sslContextMap = SslContextProvider.mapSslContext(appConfig.getSslJksPath(), appConfig.getSslJksFilePassword());
        }else {
            sslContextMap = Maps.newHashMap();
        }
        try {
            ServerBootstrap b = new ServerBootstrap();
            b.group(bossGroup, workerGroup)
                    .channel(NioServerSocketChannel.class)
                    .option(ChannelOption.SO_BACKLOG, 128)
                    .childOption(ChannelOption.SO_KEEPALIVE, true)
                    // 隧道以64KB为单位收数据, 避免自适应小缓冲在起播/分段请求阶段产生大量小帧(每帧一次WS封装+TLS记录)
                    .childOption(ChannelOption.RCVBUF_ALLOCATOR,
                            new AdaptiveRecvByteBufAllocator(64 * 1024, 64 * 1024, 64 * 1024))
                    // 大流量场景: 默认32KB/64KB写水位会在CDN高延迟链路上频繁触发"暂停读取/恢复", 把吞吐压到每RTT几十KB
                    .childOption(ChannelOption.WRITE_BUFFER_WATER_MARK,
                            new WriteBufferWaterMark(1024 * 1024, 4 * 1024 * 1024))
                    .childHandler(new ChannelInitializer<>() {
                        @Override
                        protected void initChannel(Channel ch) throws Exception {
                            ChannelPipeline p = ch.pipeline();
                            //添加sniHandler，根据域名添加对应证书到SSL解析器
                            if (appConfig.getSslListenerEnabled()) {
                                String sinDefaultFile = appConfig.getSinDefaultFile();
                                p.addLast(SslContextProvider.getSniHandler(sslContextMap,sinDefaultFile.trim()));
                            }
                            // 空闲连接自动关闭，防止半开/僵尸连接长期占用内存，0 表示关闭该功能
                            Long idleTimeoutSeconds = appConfig.getChannelIdleTimeoutSeconds();
                            if (idleTimeoutSeconds != null && idleTimeoutSeconds > 0) {
                                p.addLast(new IdleStateHandler(0, 0, idleTimeoutSeconds, TimeUnit.SECONDS));
                                p.addLast(new IdleCloseHandler());
                            }
                            p.addLast(new HttpServerCodec());
                            p.addLast(new HttpObjectAggregator(MAX_HTTP_CONTENT_LENGTH));
                            p.addLast(new ProxyLoaderHandler(appConfig));
                        }
                    });

            Channel ch = b.bind(port).sync().channel();
            log.info("代理主服务端启动，监听端口: {}", port);
            ch.closeFuture().sync();
        } finally {
            bossGroup.shutdownGracefully();
            workerGroup.shutdownGracefully();

        }
    }
}

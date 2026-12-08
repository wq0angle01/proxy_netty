package com.netty.client.gui.mux;

import com.netty.client.gui.controller.MainController;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.codec.http.FullHttpRequest;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;

/**
 * 多路复用模式下本地连接的入口处理器: 首个HTTP请求转为OPEN帧。
 */
@Slf4j
public class MuxLocalHandler extends SimpleChannelInboundHandler<FullHttpRequest> {

    private final MuxClient muxClient;

    public MuxLocalHandler(MuxClient muxClient) {
        this.muxClient = muxClient;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, FullHttpRequest request) {
        log.info("mux received proxy {} request: {}", request.method(), request.uri());
        MainController.appendToConsole("Received http request : " + request.uri() + "\n");
        muxClient.openStream(this, ctx, request);
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        if (cause instanceof IOException && cause.getMessage() != null
                && cause.getMessage().contains("Connection reset")) {
            log.debug("多路复用本地连接复位");
        } else {
            log.error("多路复用本地连接异常", cause);
            MainController.appendToConsole("Error occurred in MuxLocalHandler \n");
        }
        ctx.close();
    }
}

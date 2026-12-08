package com.netty.client.gui.mux;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.util.ReferenceCountUtil;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;

/**
 * 多路复用模式下本地连接的透明转发处理器。
 */
@Slf4j
public class MuxLocalRelayHandler extends ChannelInboundHandlerAdapter {

    private final MuxClient muxClient;
    private final int streamId;

    public MuxLocalRelayHandler(MuxClient muxClient, int streamId) {
        this.muxClient = muxClient;
        this.streamId = streamId;
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) {
        if (msg instanceof ByteBuf byteBuf) {
            muxClient.sendData(streamId, byteBuf);
            return;
        }
        ReferenceCountUtil.release(msg);
    }

    @Override
    public void channelWritabilityChanged(ChannelHandlerContext ctx) {
        muxClient.onLocalWritabilityChanged(streamId);
        ctx.fireChannelWritabilityChanged();
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        muxClient.onLocalClosed(streamId);
        ctx.fireChannelInactive();
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        if (cause instanceof IOException && cause.getMessage() != null
                && cause.getMessage().contains("Connection reset")) {
            log.debug("多路复用本地连接复位, streamId: {}", streamId);
        } else {
            log.error("多路复用本地连接异常, streamId: {}", streamId, cause);
        }
        muxClient.onLocalClosed(streamId);
        ctx.close();
    }
}

package com.netty.server.handler;

import com.netty.common.mux.MuxFrame;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.util.ReferenceCountUtil;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;

/**
 * 多路复用模式下目标连接的处理器。
 * CONNECT隧道: 原样把字节封装为DATA帧；HTTP请求: 把聚合后的响应序列化为原始字节再封装。
 */
@Slf4j
public class MuxTargetRelayHandler extends ChannelInboundHandlerAdapter {

    private final MuxWebSocketServerHandler muxHandler;
    private final int streamId;

    public MuxTargetRelayHandler(MuxWebSocketServerHandler muxHandler, int streamId) {
        this.muxHandler = muxHandler;
        this.streamId = streamId;
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) {
        if (msg instanceof ByteBuf byteBuf) {
            // CONNECT隧道模式: 原样转发(SEND DATA)
            muxHandler.sendData(streamId, byteBuf);
            return;
        }
        if (msg instanceof FullHttpResponse response) {
            try {
                ByteBuf raw = MuxFrame.serializeFullHttpResponse(response);
                muxHandler.sendData(streamId, raw);
            } finally {
                ReferenceCountUtil.release(msg);
            }
            return;
        }
        ReferenceCountUtil.release(msg);
    }

    @Override
    public void channelWritabilityChanged(ChannelHandlerContext ctx) {
        muxHandler.drainPending(streamId);
        ctx.fireChannelWritabilityChanged();
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        muxHandler.onTargetClosed(streamId);
        ctx.fireChannelInactive();
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        if (cause instanceof IOException && cause.getMessage() != null
                && cause.getMessage().contains("Connection reset")) {
            log.debug("多路复用目标连接复位, streamId: {}", streamId);
        } else {
            log.error("多路复用目标连接异常, streamId: {}", streamId, cause);
        }
        muxHandler.onTargetError(streamId, "target error");
        ctx.close();
    }
}

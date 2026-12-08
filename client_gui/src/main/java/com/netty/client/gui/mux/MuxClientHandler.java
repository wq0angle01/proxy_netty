package com.netty.client.gui.mux;

import com.netty.common.mux.MuxFrame;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.websocketx.BinaryWebSocketFrame;
import io.netty.handler.codec.http.websocketx.CloseWebSocketFrame;
import io.netty.handler.codec.http.websocketx.PingWebSocketFrame;
import io.netty.handler.codec.http.websocketx.PongWebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketClientHandshaker;
import io.netty.handler.timeout.IdleState;
import io.netty.handler.timeout.IdleStateEvent;
import io.netty.util.ReferenceCountUtil;
import lombok.extern.slf4j.Slf4j;

/**
 * 多路复用WebSocket客户端处理器: 完成握手后负责帧收发。
 */
@Slf4j
public class MuxClientHandler extends ChannelInboundHandlerAdapter {

    private final MuxClient muxClient;
    private final WebSocketClientHandshaker handshaker;

    public MuxClientHandler(MuxClient muxClient, WebSocketClientHandshaker handshaker) {
        this.muxClient = muxClient;
        this.handshaker = handshaker;
    }

    @Override
    public void channelActive(ChannelHandlerContext ctx) {
        handshaker.handshake(ctx.channel());
        ctx.fireChannelActive();
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) {
        if (!handshaker.isHandshakeComplete()) {
            try {
                handshaker.finishHandshake(ctx.channel(), (FullHttpResponse) msg);
                muxClient.onWsReady(ctx.channel());
                log.debug("多路复用WebSocket握手完成: {}", ctx.channel().remoteAddress());
            } catch (Exception e) {
                log.error("多路复用WebSocket握手失败", e);
                ctx.close();
            } finally {
                ReferenceCountUtil.release(msg);
            }
            return;
        }
        if (msg instanceof BinaryWebSocketFrame binaryFrame) {
            MuxFrame muxFrame = MuxFrame.decode(binaryFrame.content());
            if (muxFrame == null) {
                log.warn("收到非法多路复用帧, 长度: {}", binaryFrame.content().readableBytes());
                ReferenceCountUtil.release(msg);
                return;
            }
            try {
                muxClient.dispatch(muxFrame);
            } finally {
                muxFrame.release();
                ReferenceCountUtil.release(msg);
            }
            return;
        }
        if (msg instanceof PingWebSocketFrame pingFrame) {
            ctx.writeAndFlush(new PongWebSocketFrame(pingFrame.content().retain()));
            ReferenceCountUtil.release(msg);
            return;
        }
        if (msg instanceof PongWebSocketFrame) {
            ReferenceCountUtil.release(msg);
            return;
        }
        if (msg instanceof CloseWebSocketFrame) {
            ReferenceCountUtil.release(msg);
            ctx.close();
            return;
        }
        ReferenceCountUtil.release(msg);
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        muxClient.onWsClosed(ctx.channel());
        ctx.fireChannelInactive();
    }

    @Override
    public void channelWritabilityChanged(ChannelHandlerContext ctx) {
        muxClient.onWsWritabilityChanged(ctx.channel().isWritable());
        ctx.fireChannelWritabilityChanged();
    }

    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object evt) {
        if (evt instanceof IdleStateEvent event) {
            if (event.state() == IdleState.READER_IDLE) {
                log.warn("多路复用WebSocket长时间未收到数据, 主动关闭");
                ctx.close();
                return;
            }
            if (event.state() == IdleState.WRITER_IDLE) {
                ctx.writeAndFlush(new PingWebSocketFrame());
                return;
            }
        }
        ctx.fireUserEventTriggered(evt);
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        log.error("多路复用WebSocket客户端异常", cause);
        ctx.close();
    }
}

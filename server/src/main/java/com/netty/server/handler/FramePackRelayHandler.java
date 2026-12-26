package com.netty.server.handler;

import com.netty.common.enums.ChannelFlowEnum;
import com.netty.common.util.WebSocketUtil;
import io.netty.buffer.ByteBuf;
import io.netty.channel.*;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.websocketx.BinaryWebSocketFrame;
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketFrameEncoder;
import io.netty.util.ReferenceCountUtil;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;

@Slf4j
public class FramePackRelayHandler extends ChannelDuplexHandler {
    private final Channel inboundChannel;

    private final ChannelFlowEnum channelFlowEnum;

    public FramePackRelayHandler(Channel inboundChannel, ChannelFlowEnum channelFlowEnum) {
        this.inboundChannel = inboundChannel;
        this.channelFlowEnum = channelFlowEnum;
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) {
        if (inboundChannel.isActive()) {
            /*
              调试状态下需要理清channel的角色关系，在转为透明代理模式下, 存在两个流处理器进行数据交互,主要点在于两个不同的channel(ctx.channel和inboundChannel)
              ctx.channel和inboundChannel分别对应local和future的channel,但随着数据通道流向不同,其对应的角色会转变
              比如 local{ ctx.channel() } -> future{ inboundChannel }, future{ ctx.channel() } -> local{ inboundChannel }
              inboundChannel.writeAndFlush 会触发 local 或 future 的channel.writeAndFlush,也就是调用当前类重写的write方法
              而重写的write方法里的 ctx.channel() 也就是inboundChannel
            */
            inboundChannel.writeAndFlush(msg).addListener(future -> {
                if (!future.isSuccess()) {
                    // 写失败时两端都要关闭，避免残留半开连接
                    ctx.close();
                    inboundChannel.close();
                }
            });
            // 对端写缓冲达到高水位时暂停读取，防止数据在内存中无限堆积
            if (!inboundChannel.isWritable()) {
                ctx.channel().config().setAutoRead(false);
            }
        } else {
            ReferenceCountUtil.release(msg);
            ctx.close();
        }
    }

    @Override
    public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) throws Exception {
        switch (msg) {
            case BinaryWebSocketFrame frame -> {
//                log.debug("Websocket二进制帧转TCP流", frame.content().toString(CharsetUtil.UTF_8));
                // 透传原始promise, 否则上游的写失败监听永远不会被触发, 连接会静默卡死
                ByteBuf buf = frame.content();
                ctx.writeAndFlush(buf, promise);
            }
            case TextWebSocketFrame frame -> {
//                log.debug("Websocket文本帧,frame:{}", frame.text());
                super.write(ctx, msg, promise);
            }
            case ByteBuf data -> {
//                log.debug("TCP流转Websocket二进制帧,data:{}", data.toString(CharsetUtil.UTF_8));
                WebSocketFrame frame = new BinaryWebSocketFrame(data);
                ctx.writeAndFlush(frame, promise);
            }
            case FullHttpRequest request -> {
//                log.debug("TCP流转Websocket文本帧,request:{}", request.uri());
                super.write(ctx, request, promise);
            }
            case FullHttpResponse response -> {
//                log.debug("TCP流转Websocket文本帧,response:{}", response);
                WebSocketFrame frame = WebSocketUtil.convertToTextWebSocketFrame(response);
                try {
                    ctx.writeAndFlush(frame, promise);
                } finally {
                    // 响应体是HttpObjectAggregator聚合出来的池化direct buffer, 转成文本帧后原响应不再向下传递, 必须释放
                    ReferenceCountUtil.release(response);
                }
            }
            case null, default -> super.write(ctx, msg, promise);
        }
    }
    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        if (cause instanceof IOException && cause.getMessage().contains("Connection reset")) {
            log.debug("Connection was reset by the peer");
        } else {
            log.error("Error occurred in FramePackRelayHandler,channelFlow:{}", channelFlowEnum.getMsg(), cause);
        }
        ctx.close();
    }

    @Override
    public void handlerAdded(ChannelHandlerContext ctx) {
        log.debug("Websocket帧互转TCP流的通道建立");
    }

    @Override
    public void channelWritabilityChanged(ChannelHandlerContext ctx) {
        // 当前通道恢复可写后，恢复读取对端通道
        if (inboundChannel != null) {
            inboundChannel.config().setAutoRead(ctx.channel().isWritable());
        }
        ctx.fireChannelWritabilityChanged();
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        // 一侧断开时同步关闭另一侧，避免WS通道或目标连接变成僵尸通道长期占用内存
        if (inboundChannel != null && inboundChannel.isActive()) {
            inboundChannel.close();
        }
        ctx.fireChannelInactive();
    }
}

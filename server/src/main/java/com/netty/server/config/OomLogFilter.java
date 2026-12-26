package com.netty.server.config;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.turbo.TurboFilter;
import ch.qos.logback.core.spi.FilterReply;
import org.slf4j.Marker;

import java.util.concurrent.atomic.AtomicLong;

/**
 * OutOfMemoryError 日志限流。
 * direct内存耗尽时每个连接的处理失败都会打印一遍完整堆栈, 单小时可写出几十MB日志,
 * 这里把带OOM的日志限制为每10秒放行一条, 其余丢弃并计数, 在下次放行时提示丢弃条数
 */
public class OomLogFilter extends TurboFilter {

    private static final long ALLOW_INTERVAL_MILLIS = 10_000L;

    private final AtomicLong lastAllowedAt = new AtomicLong(0L);
    private final AtomicLong suppressedCount = new AtomicLong(0L);

    @Override
    public FilterReply decide(Marker marker, Logger logger, Level level, String format, Object[] params, Throwable t) {
        if (!containsOutOfMemory(t)) {
            return FilterReply.NEUTRAL;
        }
        long now = System.currentTimeMillis();
        long last = lastAllowedAt.get();
        if (now - last >= ALLOW_INTERVAL_MILLIS && lastAllowedAt.compareAndSet(last, now)) {
            long dropped = suppressedCount.getAndSet(0L);
            if (dropped > 0) {
                logger.warn("过去 {} 秒内已丢弃 {} 条 OutOfMemoryError 日志", ALLOW_INTERVAL_MILLIS / 1000, dropped);
            }
            return FilterReply.NEUTRAL;
        }
        suppressedCount.incrementAndGet();
        return FilterReply.DENY;
    }

    private boolean containsOutOfMemory(Throwable t) {
        while (t != null) {
            if (t instanceof OutOfMemoryError) {
                return true;
            }
            t = t.getCause();
        }
        return false;
    }
}

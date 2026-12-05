
package com.netty.server.entry;

import lombok.extern.slf4j.Slf4j;

import java.lang.management.ManagementFactory;
import java.lang.management.BufferPoolMXBean;
import java.lang.management.MemoryMXBean;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

@Slf4j
public class MemClearEntry {

    private final ScheduledExecutorService scheduler =
            Executors.newScheduledThreadPool(1);

    private static final long THRESHOLD = 512 * 1024 * 1024;

    public void init() {
        scheduler.scheduleWithFixedDelay(this::monitorAndClean,
                30, 30, TimeUnit.SECONDS);
    }
    public void monitorAndClean() {
        long usedDirectMemory = getDirectMemoryUsage();
        long usedHeapMemory = getHeapMemoryUsage();

        if (usedDirectMemory > THRESHOLD || usedHeapMemory > THRESHOLD) {
            // 说明: 这里不再调用 System.gc()。显式 Full GC 既无法释放仍被连接持有的直接内存,
            // 还会造成长时间的 STW 停顿; 内存边界应通过 JVM 参数(-Xmx / -XX:MaxDirectMemorySize)与连接治理(空闲超时/背压)来控制
            log.warn("内存占用偏高, direct: {} MB, heap: {} MB", usedDirectMemory / 1024 / 1024, usedHeapMemory / 1024 / 1024);
        }
    }

    private long getDirectMemoryUsage() {
        try {
            List<BufferPoolMXBean> pools = ManagementFactory.getPlatformMXBeans(BufferPoolMXBean.class);
            for (BufferPoolMXBean pool : pools) {
                if ("direct".equals(pool.getName())) {
                    return pool.getMemoryUsed();
                }
            }
        } catch (Exception e) {
            log.error("Failed to get direct memory usage", e);
        }
        return -1;
    }

    private long getHeapMemoryUsage() {
        MemoryMXBean memBean = ManagementFactory.getMemoryMXBean();
        return memBean.getHeapMemoryUsage().getUsed();
    }
}
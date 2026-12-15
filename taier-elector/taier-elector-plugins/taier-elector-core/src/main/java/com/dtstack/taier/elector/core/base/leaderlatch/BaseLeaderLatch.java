package com.dtstack.taier.elector.core.base.leaderlatch;

import com.dtstack.taier.elector.common.client.leaderlatch.ILeaderLatch;
import com.dtstack.taier.elector.common.client.leaderlatch.ILeaderLatchListener;
import com.dtstack.taier.elector.common.dto.config.leaderlatch.LeaderLatchConfig;
import com.dtstack.taier.elector.core.exception.LeaderElectorException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 主从选举抽象基类
 */
public abstract class BaseLeaderLatch implements ILeaderLatch {

    private static final Logger log = LoggerFactory.getLogger(BaseLeaderLatch.class);

    // 状态标志
    private final AtomicBoolean isRunning = new AtomicBoolean(false);
    // 是否为master节点，默认为false
    private final AtomicBoolean isLeader = new AtomicBoolean(false);

    // 判断是否为刚启动
    private final AtomicBoolean isFirstStart = new AtomicBoolean(false);

    protected String latchPath;
    protected String localAddress;
    private final List<ILeaderLatchListener> listeners = new ArrayList<>();

    public String getLatchPath() {
        return latchPath;
    }

    public String getLocalAddress() {
        return localAddress;
    }


    @Override
    public void addListener(ILeaderLatchListener listener) {
        this.listeners.add(listener);
    }

    /**
     * 触发是否为master节点事件
     */
    protected void fireLeaderEvent(boolean isLeader) {
        for (ILeaderLatchListener listener : listeners) {
            if (isLeader) {
                listener.isLeader();
            } else {
                listener.notLeader();
            }
        }
    }

    /**
     * 获取监听器列表（用于子类）
     */
    protected List<ILeaderLatchListener> getListeners() {
        return listeners;
    }

    /**
     * 开始进行主从选举
     */
    @Override
    public void start(LeaderLatchConfig leaderLatchConfig) {
        // 使用 CAS 操作来确保只能有一个线程成功启动
        if (!isRunning.compareAndSet(false, true)) {
            log.info("[{}] latchPath={}, localAddress={} - is already running or concurrent start attempt",
                    getClass().getSimpleName(), latchPath, localAddress);
            return;
        }
        // 初始化核心路径 & 本地服务地址
        this.latchPath = leaderLatchConfig.getLatchPath();
        this.localAddress = leaderLatchConfig.getLocalAddress();

        log.info("[{}] latchPath={}, localAddress={} - Starting",
                getClass().getSimpleName(), latchPath, localAddress);

        try {
            // start初始化
            initStart(leaderLatchConfig);

            // 核心开始主从实现
            tryBecomeLeader();

            // 注册关闭钩子
            Runtime.getRuntime().addShutdownHook(new Thread(this::close));
        } catch (Exception e) {
            // 如果启动过程中出现异常，重置运行状态
            isRunning.set(false);
            log.error("[{}] latchPath={}, localAddress={} - Failed to start",
                    getClass().getSimpleName(), latchPath, localAddress, e);
            throw new RuntimeException("Failed to start " + getClass().getName(), e);
        }
    }

    // 初始化启动主从选举
    protected void initStart(LeaderLatchConfig leaderLatchConfig) {
        // skip by default
    }

    /**
     * 核心实现启动主从选举服务
     */
    public void tryBecomeLeader() {
        boolean success = acquireLeadership();
        if (success) {
            // 成为主节点
            becomeLeader();
        } else {
            // 成为从节点
            becomeFollower();
        }
    }

    /**
     * 尝试成为master节点
     * @return boolean
     */
    protected boolean acquireLeadership() {
        throw new LeaderElectorException("no support acquireLeadership method!");
    }

    /**
     * 关闭主从选举服务
     */
    @Override
    public void close() {
        if (!isRunning.compareAndSet(true, false)) {
            log.info("[{}] latchPath={}, localAddress={} - is not running or already closed",
                    getClass().getSimpleName(), latchPath, localAddress);
            return;
        }

        log.info("[{}] latchPath={}, localAddress={} - Closing",
                getClass().getSimpleName(), latchPath, localAddress);

        // 业务层完成关闭处理
        doClose(latchPath, localAddress);

        // 业务层处理完后，确保当前节点成为从节点
        becomeFollower();
    }

    /**
     * 成为master节点时的处理逻辑
     */
    protected void becomeLeader() {
        if (isLeader.compareAndSet(false, true)) {
            log.info("[{}] latchPath={}, localAddress={} - Becoming leader",
                    getClass().getSimpleName(), latchPath, localAddress);

            // 执行成为master节点的逻辑
            doBecomeLeader();

            // 通知监听器
            fireLeaderEvent(true);
        }else {
            log.info("[{}] latchPath={}, localAddress={} - Already leader or concurrent leader election",
                    getClass().getSimpleName(), latchPath, localAddress);
        }
    }

    /**
     * 成为follower节点时的处理逻辑
     */
    protected void becomeFollower() {
        // 初次启动场景若是从节点，打印特殊日志
        if (isFirstStart.compareAndSet(false, true)) {
            log.info("[{}] latchPath={}, localAddress={} - Fist Becoming follower",
                    getClass().getSimpleName(), latchPath, localAddress);
            // 执行成为master节点的逻辑
            doBecomeFollower();
            // 通知监听器
            fireLeaderEvent(false);
            return;
        }

        // 后续主节点切换为从节点情况
        if (isLeader.compareAndSet(false, true)) {
            log.info("[{}] latchPath={}, localAddress={} - Becoming follower",
                    getClass().getSimpleName(), latchPath, localAddress);
            // 执行成为master节点的逻辑
            doBecomeFollower();
            // 通知监听器
            fireLeaderEvent(false);
        }else {
            log.info("[{}] latchPath={}, localAddress={} - Already follower",
                    getClass().getSimpleName(), latchPath, localAddress);
        }
    }

    @Override
    public boolean isLeader() {
        return isLeader.get();
    }

    public boolean isRunning() {
        return isRunning.get();
    }

    /**
     * 核心实现启动主从选举服务
     * @param latchPath String
     * @param localAddress String
     */
    public abstract void doClose(String latchPath, String localAddress);

    /**
     * 核心实现成为master节点时的处理逻辑
     * @param
     * @return void
     */
    public abstract void doBecomeLeader();

    /**
     * 核心实现成为follower节点时的处理逻辑
     * @param
     * @return void
     */
    public abstract void doBecomeFollower();
}

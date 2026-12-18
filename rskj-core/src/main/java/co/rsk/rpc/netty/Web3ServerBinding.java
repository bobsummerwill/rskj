package co.rsk.rpc.netty;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;

import java.net.InetAddress;

final class Web3ServerBinding implements AutoCloseable {
    private EventLoopGroup bossGroup;
    private EventLoopGroup workerGroup;
    private Channel channel;

    synchronized void bind(ServerBootstrap bootstrap, InetAddress address, int port) {
        if (bossGroup != null) {
            throw new IllegalStateException("RPC server already started");
        }

        bossGroup = new NioEventLoopGroup();
        try {
            workerGroup = new NioEventLoopGroup();
            ChannelFuture bind = bootstrap.group(bossGroup, workerGroup).bind(address, port).await();
            if (!bind.isSuccess()) {
                throw new IllegalStateException("Could not bind RPC server", bind.cause());
            }
            channel = bind.channel();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while binding RPC server", e);
        } finally {
            // The node runner only stops services that finished starting.
            if (channel == null) {
                close();
            }
        }
    }

    @Override
    public synchronized void close() {
        try {
            if (channel != null) {
                channel.close().awaitUninterruptibly();
            }
        } finally {
            channel = null;
            if (bossGroup != null) {
                bossGroup.shutdownGracefully();
                bossGroup = null;
            }
            if (workerGroup != null) {
                workerGroup.shutdownGracefully();
                workerGroup = null;
            }
        }
    }
}

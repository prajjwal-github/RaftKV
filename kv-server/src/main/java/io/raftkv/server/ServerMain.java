package io.raftkv.server;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.CountDownLatch;

/**
 * Main entrypoint for running a standalone RaftKV cluster node.
 */
public final class ServerMain {

    private static final Logger log = LoggerFactory.getLogger(ServerMain.class);

    private ServerMain() {
    }

    public static void main(String[] args) throws InterruptedException {
        ServerConfig config = ServerConfig.fromEnv();
        RaftServerNode node = new RaftServerNode(config);
        CountDownLatch shutdown = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Shutting down RaftServerNode {}", config.nodeId());
            node.close();
            shutdown.countDown();
        }, "raftkv-shutdown"));

        node.start();
        shutdown.await();
    }
}

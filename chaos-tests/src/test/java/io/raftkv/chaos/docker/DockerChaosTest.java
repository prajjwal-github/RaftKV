package io.raftkv.chaos.docker;

import eu.rekawek.toxiproxy.Proxy;
import eu.rekawek.toxiproxy.ToxiproxyClient;
import eu.rekawek.toxiproxy.model.ToxicDirection;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.ToxiproxyContainer;
import org.testcontainers.utility.DockerImageName;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Docker + Testcontainers + Toxiproxy network chaos scenario.
 *
 * <p>Automatically skips with an explicit assumption message when the Docker daemon
 * is unavailable in the host environment.
 */
class DockerChaosTest {

    @Test
    void toxiproxyNetworkFaultScenarioWhenDockerAvailable() throws Exception {
        Assumptions.assumeTrue(
            DockerClientFactory.instance().isDockerAvailable(),
            "Docker daemon unavailable in this environment; scenario marked NOT RUN");

        try (Network network = Network.newNetwork();
             ToxiproxyContainer toxiproxy = new ToxiproxyContainer(
                 DockerImageName.parse("ghcr.io/shopify/toxiproxy:2.9.0"))
                 .withNetwork(network)) {
            toxiproxy.start();
            ToxiproxyClient client = new ToxiproxyClient(toxiproxy.getHost(), toxiproxy.getControlPort());
            Proxy proxy = client.createProxy("raft-link", "0.0.0.0:8666", "127.0.0.1:9001");
            proxy.toxics().latency("slow-wan", ToxicDirection.DOWNSTREAM, 120);
            assertThat(proxy.isEnabled()).isTrue();
        }
    }
}

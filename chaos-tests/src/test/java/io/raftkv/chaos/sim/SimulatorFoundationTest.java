package io.raftkv.chaos.sim;

import io.raftkv.core.api.ClusterConfig;
import io.raftkv.core.api.NodeId;
import io.raftkv.core.api.Term;
import io.raftkv.core.message.AppendEntriesRequest;
import io.raftkv.core.message.RaftMessage;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class SimulatorFoundationTest {

    private static final NodeId N1 = new NodeId("n1");
    private static final NodeId N2 = new NodeId("n2");
    private static final NodeId N3 = new NodeId("n3");

    @Test
    void eventSchedulerOrdersStrictlyByTimestampThenSequence() {
        EventScheduler scheduler = new EventScheduler();
        List<String> executed = new ArrayList<>();

        scheduler.scheduleAt(50L, "t50-first", () -> executed.add("t50-1"));
        scheduler.scheduleAt(10L, "t10-first", () -> executed.add("t10-1"));
        scheduler.scheduleAt(50L, "t50-second", () -> executed.add("t50-2"));
        scheduler.scheduleAt(10L, "t10-second", () -> executed.add("t10-2"));

        while (scheduler.hasNext()) {
            scheduler.pollNext().action().run();
        }

        assertThat(executed).containsExactly("t10-1", "t10-2", "t50-1", "t50-2");
    }

    @Test
    void simulatedNetworkDelaysDropsDuplicatesAndReordersDeterministically() {
        VirtualClock clock = new VirtualClock();
        EventScheduler scheduler = new EventScheduler();
        TraceRecorder trace = new TraceRecorder(true);
        NetworkFaultConfig faults = new NetworkFaultConfig(5L, 15L, 0.25, 0.30, 0.50, 30L);
        SimulatedNetwork net = new SimulatedNetwork(clock, scheduler, new SeededRandom(42L), faults, trace);

        List<Long> receivedSeqs = new ArrayList<>();
        for (long seq = 1; seq <= 40; seq++) {
            AppendEntriesRequest msg = new AppendEntriesRequest(
                new Term(1), N1, 0, Term.ZERO, List.of(), 0, seq);
            net.send(N1, N2, msg, (from, m) -> receivedSeqs.add(((AppendEntriesRequest) m).sequenceId()));
        }

        while (scheduler.hasNext()) {
            var ev = scheduler.pollNext();
            clock.advanceTo(ev.deliverAtMillis());
            ev.action().run();
        }

        assertThat(net.sentCount()).isEqualTo(40);
        assertThat(net.droppedByFaultCount()).isGreaterThan(0);
        assertThat(net.duplicatedCount()).isGreaterThan(0);
        assertThat(receivedSeqs.size()).isGreaterThan(20);
        // Verify reordering actually occurred at least once across the 40 messages.
        boolean outOfOrder = false;
        for (int i = 1; i < receivedSeqs.size(); i++) {
            if (receivedSeqs.get(i) < receivedSeqs.get(i - 1)) {
                outOfOrder = true;
                break;
            }
        }
        assertThat(outOfOrder).isTrue();
    }

    @Test
    void simulatedNetworkSupportsSymmetricAndAsymmetricPartitionsAndHealing() {
        VirtualClock clock = new VirtualClock();
        EventScheduler scheduler = new EventScheduler();
        TraceRecorder trace = new TraceRecorder(true);
        SimulatedNetwork net = new SimulatedNetwork(
            clock, scheduler, new SeededRandom(7L), NetworkFaultConfig.reliable(5L), trace);

        List<String> deliveries = new ArrayList<>();
        RaftMessage hb = new AppendEntriesRequest(new Term(1), N1, 0, Term.ZERO, List.of(), 0, 1L);

        // Asymmetric link block: N1 -> N2 blocked, N2 -> N1 still open.
        net.blockLink(N1, N2);
        net.send(N1, N2, hb, (from, m) -> deliveries.add("n1->n2"));
        net.send(N2, N1, hb, (from, m) -> deliveries.add("n2->n1"));
        drain(clock, scheduler);
        assertThat(deliveries).containsExactly("n2->n1");

        // Symmetric partition isolates N3 from {N1, N2}.
        deliveries.clear();
        net.healAll();
        net.partition(Set.of(N3), Set.of(N1, N2));
        net.send(N1, N3, hb, (from, m) -> deliveries.add("n1->n3"));
        net.send(N3, N1, hb, (from, m) -> deliveries.add("n3->n1"));
        net.send(N1, N2, hb, (from, m) -> deliveries.add("n1->n2"));
        drain(clock, scheduler);
        assertThat(deliveries).containsExactly("n1->n2");

        // Heal restores full connectivity.
        deliveries.clear();
        net.healAll();
        net.send(N1, N3, hb, (from, m) -> deliveries.add("n1->n3"));
        net.send(N3, N1, hb, (from, m) -> deliveries.add("n3->n1"));
        drain(clock, scheduler);
        assertThat(deliveries).containsExactlyInAnyOrder("n1->n3", "n3->n1");
    }

    @Test
    void sameSeedProducesByteIdenticalTrace() {
        ClusterConfig cfg = ClusterConfig.ofVoters(N1, N2, N3);

        TraceRecorder traceA = runSampleSim(123456789L, cfg);
        TraceRecorder traceB = runSampleSim(123456789L, cfg);
        TraceRecorder traceOtherSeed = runSampleSim(987654321L, cfg);

        assertThat(traceA.lines()).isNotEmpty();
        assertThat(traceA.asText()).isEqualTo(traceB.asText());
        assertThat(traceA.sha256Hex()).isEqualTo(traceB.sha256Hex());
        assertThat(traceA.sha256Hex()).isNotEqualTo(traceOtherSeed.sha256Hex());
    }

    private static TraceRecorder runSampleSim(long seed, ClusterConfig cfg) {
        DeterministicSimulator sim = new DeterministicSimulator(seed, cfg, NetworkFaultConfig.hostile());
        sim.start();
        sim.runUntilMillis(500L);
        return sim.trace();
    }

    private static void drain(VirtualClock clock, EventScheduler scheduler) {
        while (scheduler.hasNext()) {
            var ev = scheduler.pollNext();
            clock.advanceTo(ev.deliverAtMillis());
            ev.action().run();
        }
    }
}

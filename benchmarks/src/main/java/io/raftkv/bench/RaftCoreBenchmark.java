package io.raftkv.bench;

import io.raftkv.core.api.Bytes;
import io.raftkv.core.api.ClusterConfig;
import io.raftkv.core.api.EntryType;
import io.raftkv.core.api.LogEntry;
import io.raftkv.core.api.NodeId;
import io.raftkv.core.api.PersistentState;
import io.raftkv.core.api.RandomSource;
import io.raftkv.core.api.Term;
import io.raftkv.core.engine.MutationConfig;
import io.raftkv.core.engine.RaftConfig;
import io.raftkv.core.engine.RaftEffect;
import io.raftkv.core.engine.RaftEvent;
import io.raftkv.core.engine.RaftNode;
import io.raftkv.core.engine.TimerType;
import io.raftkv.core.message.AppendEntriesResponse;
import io.raftkv.server.KvCommand;
import io.raftkv.server.KvStateMachine;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

/**
 * JMH microbenchmarks for RaftKV consensus core and KV state machine throughput.
 */
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@Warmup(iterations = 2, time = 1)
@Measurement(iterations = 3, time = 1)
@Fork(1)
@State(Scope.Thread)
public class RaftCoreBenchmark {

    private KvStateMachine kv;
    private long kvIndex;
    private Bytes encodedPut;

    private RaftNode singleNodeLeader;
    private long reqId;

    private Bytes encodedCommand;

    @Setup
    public void setup() {
        kv = new KvStateMachine();
        kvIndex = 1L;
        encodedPut = new KvCommand.Put(1L, 1L, "bench-key", Bytes.fromUtf8("bench-value-123456")).encode();
        encodedCommand = Bytes.fromUtf8("put:k=v");

        NodeId n1 = new NodeId("n1");
        singleNodeLeader = new RaftNode(
            n1,
            ClusterConfig.ofVoters(n1),
            PersistentState.INITIAL,
            List.of(),
            Optional.empty(),
            RaftConfig.defaults().withPreVote(false).withSnapshotThreshold(0L),
            () -> 1_000L,
            new RandomSource() {
                @Override
                public int nextInt(int bound) {
                    return 0;
                }

                @Override
                public long nextLong() {
                    return 0L;
                }
            },
            MutationConfig.NONE
        );
        singleNodeLeader.start();
        for (RaftEffect eff : singleNodeLeader.handle(new RaftEvent.TimerFired(TimerType.ELECTION, 1L))) {
            if (eff instanceof RaftEffect.PersistState p) {
                singleNodeLeader.handle(new RaftEvent.PersistCompleted(p.persistId(), true));
            } else if (eff instanceof RaftEffect.AppendLogEntries a) {
                singleNodeLeader.handle(new RaftEvent.PersistCompleted(a.persistId(), true));
            }
        }
        reqId = 1L;
    }

    @Benchmark
    public Bytes kvStateMachineApplyPut() {
        return kv.apply(kvIndex++, encodedPut);
    }

    @Benchmark
    public int raftNodeSingleLeaderProposeAndCommit() {
        List<RaftEffect> effects = singleNodeLeader.handle(new RaftEvent.ClientPropose(reqId++, encodedCommand));
        int count = effects.size();
        for (RaftEffect eff : effects) {
            if (eff instanceof RaftEffect.AppendLogEntries a) {
                count += singleNodeLeader.handle(new RaftEvent.PersistCompleted(a.persistId(), true)).size();
            }
        }
        return count;
    }

    @Benchmark
    public LogEntry constructImmutableLogEntryAndResponse() {
        AppendEntriesResponse r = new AppendEntriesResponse(new Term(1), true, 1L, 0L, null, 1L);
        return new LogEntry(1L, r.term(), EntryType.COMMAND, encodedCommand);
    }

    public static void main(String[] args) throws Exception {
        Options opt = new OptionsBuilder()
            .include(RaftCoreBenchmark.class.getSimpleName())
            .build();
        new Runner(opt).run();
    }
}

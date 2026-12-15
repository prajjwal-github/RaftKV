package io.raftkv.transport;

import com.google.protobuf.ByteString;
import io.raftkv.core.api.Bytes;
import io.raftkv.core.api.ClusterConfig;
import io.raftkv.core.api.EntryType;
import io.raftkv.core.api.LogEntry;
import io.raftkv.core.api.NodeId;
import io.raftkv.core.api.Term;
import io.raftkv.core.message.AppendEntriesRequest;
import io.raftkv.core.message.AppendEntriesResponse;
import io.raftkv.core.message.InstallSnapshotRequest;
import io.raftkv.core.message.InstallSnapshotResponse;
import io.raftkv.core.message.RaftMessage;
import io.raftkv.core.message.RequestVoteRequest;
import io.raftkv.core.message.RequestVoteResponse;
import io.raftkv.proto.AppendEntriesReqProto;
import io.raftkv.proto.AppendEntriesRespProto;
import io.raftkv.proto.ClusterConfigProto;
import io.raftkv.proto.EntryTypeProto;
import io.raftkv.proto.InstallSnapshotReqProto;
import io.raftkv.proto.InstallSnapshotRespProto;
import io.raftkv.proto.LogEntryProto;
import io.raftkv.proto.RaftEnvelope;
import io.raftkv.proto.RequestVoteReqProto;
import io.raftkv.proto.RequestVoteRespProto;

import java.util.List;
import java.util.Set;
import java.util.TreeSet;

/**
 * Bidirectional conversion between immutable {@code raft-core} message records and Protobuf messages.
 */
public final class RaftProtoCodec {

    private RaftProtoCodec() {
    }

    public static RaftEnvelope toEnvelope(NodeId sender, RaftMessage message) {
        RaftEnvelope.Builder builder = RaftEnvelope.newBuilder().setSenderId(sender.id());
        switch (message) {
            case RequestVoteRequest rv -> builder.setRequestVoteReq(
                RequestVoteReqProto.newBuilder()
                    .setTerm(rv.term().value())
                    .setCandidateId(rv.candidateId().id())
                    .setLastLogIndex(rv.lastLogIndex())
                    .setLastLogTerm(rv.lastLogTerm().value())
                    .setPreVote(rv.preVote())
                    .build());
            case RequestVoteResponse rvr -> builder.setRequestVoteResp(
                RequestVoteRespProto.newBuilder()
                    .setTerm(rvr.term().value())
                    .setVoteGranted(rvr.voteGranted())
                    .setPreVote(rvr.preVote())
                    .setRequestTerm(rvr.requestTerm().value())
                    .build());
            case AppendEntriesRequest ae -> {
                AppendEntriesReqProto.Builder aeBuilder = AppendEntriesReqProto.newBuilder()
                    .setTerm(ae.term().value())
                    .setLeaderId(ae.leaderId().id())
                    .setPrevLogIndex(ae.prevLogIndex())
                    .setPrevLogTerm(ae.prevLogTerm().value())
                    .setLeaderCommit(ae.leaderCommit())
                    .setSequenceId(ae.sequenceId());
                for (LogEntry entry : ae.entries()) {
                    aeBuilder.addEntries(toProto(entry));
                }
                builder.setAppendEntriesReq(aeBuilder.build());
            }
            case AppendEntriesResponse aer -> {
                AppendEntriesRespProto.Builder aerBuilder = AppendEntriesRespProto.newBuilder()
                    .setTerm(aer.term().value())
                    .setSuccess(aer.success())
                    .setMatchIndex(aer.matchIndex())
                    .setConflictIndex(aer.conflictIndex())
                    .setSequenceId(aer.sequenceId());
                if (aer.conflictTerm() != null) {
                    aerBuilder.setHasConflictTerm(true).setConflictTerm(aer.conflictTerm().value());
                }
                builder.setAppendEntriesResp(aerBuilder.build());
            }
            case InstallSnapshotRequest is -> builder.setInstallSnapshotReq(
                InstallSnapshotReqProto.newBuilder()
                    .setTerm(is.term().value())
                    .setLeaderId(is.leaderId().id())
                    .setLastIncludedIndex(is.lastIncludedIndex())
                    .setLastIncludedTerm(is.lastIncludedTerm().value())
                    .setLastIncludedConfig(toProto(is.lastIncludedConfig()))
                    .setOffset(is.offset())
                    .setData(ByteString.copyFrom(is.data().toByteArray()))
                    .setDone(is.done())
                    .build());
            case InstallSnapshotResponse isr -> builder.setInstallSnapshotResp(
                InstallSnapshotRespProto.newBuilder()
                    .setTerm(isr.term().value())
                    .setNextOffset(isr.nextOffset())
                    .setSuccess(isr.success())
                    .build());
        }
        return builder.build();
    }

    public static RaftMessage fromEnvelope(RaftEnvelope env) {
        return switch (env.getPayloadCase()) {
            case REQUEST_VOTE_REQ -> {
                RequestVoteReqProto p = env.getRequestVoteReq();
                yield new RequestVoteRequest(
                    new Term(p.getTerm()),
                    new NodeId(p.getCandidateId()),
                    p.getLastLogIndex(),
                    new Term(p.getLastLogTerm()),
                    p.getPreVote());
            }
            case REQUEST_VOTE_RESP -> {
                RequestVoteRespProto p = env.getRequestVoteResp();
                yield new RequestVoteResponse(
                    new Term(p.getTerm()),
                    p.getVoteGranted(),
                    p.getPreVote(),
                    new Term(p.getRequestTerm()));
            }
            case APPEND_ENTRIES_REQ -> {
                AppendEntriesReqProto p = env.getAppendEntriesReq();
                List<LogEntry> entries = p.getEntriesList().stream()
                    .map(RaftProtoCodec::fromProto)
                    .toList();
                yield new AppendEntriesRequest(
                    new Term(p.getTerm()),
                    new NodeId(p.getLeaderId()),
                    p.getPrevLogIndex(),
                    new Term(p.getPrevLogTerm()),
                    entries,
                    p.getLeaderCommit(),
                    p.getSequenceId());
            }
            case APPEND_ENTRIES_RESP -> {
                AppendEntriesRespProto p = env.getAppendEntriesResp();
                yield new AppendEntriesResponse(
                    new Term(p.getTerm()),
                    p.getSuccess(),
                    p.getMatchIndex(),
                    p.getConflictIndex(),
                    p.getHasConflictTerm() ? new Term(p.getConflictTerm()) : null,
                    p.getSequenceId());
            }
            case INSTALL_SNAPSHOT_REQ -> {
                InstallSnapshotReqProto p = env.getInstallSnapshotReq();
                yield new InstallSnapshotRequest(
                    new Term(p.getTerm()),
                    new NodeId(p.getLeaderId()),
                    p.getLastIncludedIndex(),
                    new Term(p.getLastIncludedTerm()),
                    fromProto(p.getLastIncludedConfig()),
                    p.getOffset(),
                    Bytes.copyOf(p.getData().toByteArray()),
                    p.getDone());
            }
            case INSTALL_SNAPSHOT_RESP -> {
                InstallSnapshotRespProto p = env.getInstallSnapshotResp();
                yield new InstallSnapshotResponse(
                    new Term(p.getTerm()),
                    p.getNextOffset(),
                    p.getSuccess());
            }
            case PAYLOAD_NOT_SET -> throw new IllegalArgumentException("Empty RaftEnvelope payload");
        };
    }

    private static LogEntryProto toProto(LogEntry entry) {
        return LogEntryProto.newBuilder()
            .setIndex(entry.index())
            .setTerm(entry.term().value())
            .setType(switch (entry.type()) {
                case COMMAND -> EntryTypeProto.ENTRY_COMMAND;
                case NOOP -> EntryTypeProto.ENTRY_NOOP;
                case CONFIGURATION -> EntryTypeProto.ENTRY_CONFIGURATION;
            })
            .setData(ByteString.copyFrom(entry.data().toByteArray()))
            .build();
    }

    private static LogEntry fromProto(LogEntryProto p) {
        EntryType type = switch (p.getType()) {
            case ENTRY_COMMAND -> EntryType.COMMAND;
            case ENTRY_NOOP -> EntryType.NOOP;
            case ENTRY_CONFIGURATION -> EntryType.CONFIGURATION;
            case UNRECOGNIZED -> throw new IllegalArgumentException("Unknown EntryTypeProto: " + p.getType());
        };
        return new LogEntry(p.getIndex(), new Term(p.getTerm()), type, Bytes.copyOf(p.getData().toByteArray()));
    }

    private static ClusterConfigProto toProto(ClusterConfig cfg) {
        ClusterConfigProto.Builder b = ClusterConfigProto.newBuilder();
        cfg.voters().forEach(v -> b.addVoters(v.id()));
        cfg.learners().forEach(l -> b.addLearners(l.id()));
        return b.build();
    }

    private static ClusterConfig fromProto(ClusterConfigProto p) {
        Set<NodeId> voters = new TreeSet<>();
        p.getVotersList().forEach(v -> voters.add(new NodeId(v)));
        Set<NodeId> learners = new TreeSet<>();
        p.getLearnersList().forEach(l -> learners.add(new NodeId(l)));
        return new ClusterConfig(voters, learners);
    }
}

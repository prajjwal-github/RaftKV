package io.raftkv.chaos.history;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

/**
 * Exports Jepsen-style operation histories as JSON and EDN artifacts for post-mortem debugging.
 */
public final class HistoryExporter {

    private static final ObjectMapper MAPPER = new ObjectMapper()
        .enable(SerializationFeature.INDENT_OUTPUT);

    private HistoryExporter() {
    }

    public static void writeArtifacts(Path directory, String namePrefix, List<KvOperation> history) {
        try {
            Files.createDirectories(directory);
            Path jsonPath = directory.resolve(namePrefix + ".json");
            Path ednPath = directory.resolve(namePrefix + ".edn");
            MAPPER.writeValue(jsonPath.toFile(), history);
            Files.writeString(ednPath, toEdn(history), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to write history artifacts", e);
        }
    }

    public static String toEdn(List<KvOperation> history) {
        StringBuilder sb = new StringBuilder();
        sb.append("[\n");
        for (KvOperation op : history) {
            sb.append(" {:id ").append(op.id())
                .append(" :client ").append(op.clientId())
                .append(" :type :").append(op.outcome().name().toLowerCase())
                .append(" :f :").append(op.opType().name().toLowerCase())
                .append(" :key ").append(quote(op.key()))
                .append(" :value ").append(quote(op.value()))
                .append(" :expected ").append(quote(op.expectedValue()))
                .append(" :invoke-seq ").append(op.invokeSeq())
                .append(" :return-seq ").append(op.returnSeq())
                .append(" :ok ").append(op.resultOk())
                .append(" :found ").append(op.resultFound())
                .append(" :result ").append(quote(op.resultValue()))
                .append("}\n");
        }
        sb.append("]\n");
        return sb.toString();
    }

    private static String quote(String s) {
        if (s == null) {
            return "nil";
        }
        return "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
    }
}

/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * The ASF licenses this file to you under the Apache License, Version 2.0.
 */

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import org.apache.iceberg.view.RefreshState;
import org.apache.iceberg.view.RefreshStateParser;
import org.apache.iceberg.view.SourceState;
import org.apache.iceberg.view.SourceTableState;
import org.apache.iceberg.view.SourceViewState;

/** VJ consumes only the named index and the files explicitly referenced by its samples. */
public final class VerifyRefreshState {
  private static final ObjectMapper JSON =
      new ObjectMapper().enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION);
  private static final String PUBLICATION = "novarocks.doc.v2.record.novarocks.mv~publication";

  private static void require(boolean ok, String message) {
    if (!ok) {
      throw new IllegalArgumentException(message);
    }
  }

  private static long number(JsonNode node, String key) {
    JsonNode value = node.path(key);
    require(value.isIntegralNumber() && value.canConvertToLong(), "invalid integer " + key);
    return value.longValue();
  }

  private static String text(JsonNode node, String key) {
    String value = node.path(key).textValue();
    require(value != null && !value.isEmpty(), "invalid text " + key);
    return value;
  }

  private static void uuid(JsonNode node, String key) {
    String value = text(node, key);
    require(UUID.fromString(value).toString().equals(value), "invalid UUID " + key);
  }

  private static String digest(byte[] bytes) throws Exception {
    StringBuilder result = new StringBuilder();
    for (byte b : MessageDigest.getInstance("SHA-256").digest(bytes)) {
      result.append(String.format("%02x", b));
    }
    return result.toString();
  }

  private static Path input(Path directory, JsonNode sample, String field) throws Exception {
    Path file = Path.of(text(sample, field));
    require(!file.isAbsolute(), "expected relative " + field);
    Path path = directory.resolve(file).toRealPath();
    require(path.startsWith(directory), "sample path escapes its index directory");
    return path;
  }

  private static void verifyCarrier(JsonNode sample, JsonNode metadata, String raw) {
    if (metadata.has("metadata")) {
      metadata = metadata.get("metadata");
    }
    uuid(metadata, "table-uuid");
    require(text(metadata, "table-uuid").equals(text(sample, "storage_uuid")), "wrong S");
    long id = number(metadata, "current-snapshot-id");
    require(id == number(sample, "scan_snapshot"), "wrong scan snapshot");
    Map<Long, JsonNode> snapshots = new HashMap<>();
    for (JsonNode snapshot : metadata.path("snapshots")) {
      require(snapshots.put(number(snapshot, "snapshot-id"), snapshot) == null, "duplicate snapshot");
    }
    while (true) {
      JsonNode snapshot = snapshots.remove(id);
      require(snapshot != null, "missing or cyclic S ancestry");
      JsonNode summary = snapshot.path("summary");
      String operation = text(summary, "operation");
      if (!operation.equals("replace")) {
        require(Set.of("append", "delete", "overwrite").contains(operation), "invalid operation");
        require(id == number(sample, "publication_snapshot"), "wrong publication snapshot");
        text(summary, PUBLICATION);
        require(text(summary, "refresh-state").equals(raw), "raw summary text differs");
        return;
      }
      id = number(snapshot, "parent-snapshot-id");
    }
  }

  private static Set<JsonNode> sources(JsonNode state) {
    JsonNode sources = state.path("source-states");
    require(sources.isArray(), "missing source-states");
    Set<JsonNode> facts = new HashSet<>();
    for (JsonNode source : sources) {
      require(facts.add(source), "duplicate source fact");
      uuid(source, "uuid");
      text(source, "catalog");
      text(source, "name");
      JsonNode namespace = source.path("namespace");
      require(namespace.isArray() && !namespace.isEmpty(), "empty namespace");
      for (JsonNode component : namespace) {
        require(component.isTextual() && !component.asText().isEmpty(), "invalid namespace");
      }
      switch (text(source, "type")) {
        case "view":
          require(number(source, "version-id") > 0 && source.size() == 6, "invalid view");
          break;
        case "table":
          int fields = 5;
          if (source.has("ref")) {
            text(source, "ref");
            fields++;
          }
          if (source.has("snapshot-id")) {
            require(number(source, "snapshot-id") != RefreshState.NO_SNAPSHOT_ID, "sentinel ID");
            fields++;
          } else {
            require("main".equals(text(source, "ref")), "empty endpoint outside main");
          }
          require(source.size() == fields, "unexpected table fields");
          break;
        default:
          throw new IllegalArgumentException("unknown source type");
      }
    }
    return facts;
  }

  private static void verify(Path directory, JsonNode sample) throws Exception {
    Path file = input(directory, sample, "raw");
    require(digest(Files.readAllBytes(file)).equals(text(sample, "sha256")), "wrong raw digest");
    String raw = Files.readString(file);
    verifyCarrier(sample, JSON.readTree(input(directory, sample, "metadata").toFile()), raw);

    // The pinned parser does not expose view-uuid or distinguish omission from explicit null.
    JsonNode state = JSON.readTree(raw);
    JsonNode expected = sample.path("expected");
    uuid(state, "view-uuid");
    require(state.size() == 4 && text(state, "view-uuid").equals(text(expected, "view-uuid")),
        "unexpected top-level keys or target V");
    long version = number(state, "view-version-id");
    long start = number(state, "refresh-start-timestamp-ms");
    require(version > 0 && version == number(expected, "view-version-id"), "wrong V version");
    require(start >= 0 && start == number(expected, "refresh-start-timestamp-ms"), "wrong start");
    require(sources(state).equals(sources(expected)), "source set differs from frozen inputs");

    // Compare the actual parser objects to the same text, keeping all repeated UUIDs.
    RefreshState parsed = RefreshStateParser.fromJson(raw);
    require(parsed.viewVersionId() == version && parsed.refreshStartTimestampMs() == start,
        "Iceberg version or time differs");
    List<SourceState> actual = parsed.sourceStates();
    JsonNode array = state.get("source-states");
    require(array.size() == actual.size(), "Iceberg source count differs");
    for (int i = 0; i < array.size(); ++i) {
      JsonNode source = array.get(i);
      SourceState read = actual.get(i);
      require(read.type().equals(text(source, "type"))
          && read.catalog().equals(text(source, "catalog"))
          && read.name().equals(text(source, "name"))
          && read.uuid().equals(text(source, "uuid"))
          && source.get("namespace").equals(JSON.valueToTree(read.namespace())),
          "Iceberg source identity differs at " + i);
      if (read instanceof SourceTableState) {
        SourceTableState table = (SourceTableState) read;
        long id = source.has("snapshot-id")
            ? number(source, "snapshot-id") : RefreshState.NO_SNAPSHOT_ID;
        require(table.snapshotId() == id && Objects.equals(table.ref(), source.path("ref").textValue()),
            "Iceberg table endpoint differs at " + i);
      } else {
        require(read instanceof SourceViewState
            && ((SourceViewState) read).versionId() == number(source, "version-id"),
            "Iceberg view endpoint differs at " + i);
      }
    }
  }

  public static void main(String[] args) throws Exception {
    JsonNode samples = JSON.readTree(Path.of(args[0]).toFile()).path("samples");
    Path directory = Path.of(args[1]).toRealPath();
    require(samples.isArray() && !samples.isEmpty(), "empty sample index");
    boolean failed = false;
    for (JsonNode sample : samples) {
      ObjectNode status = JSON.createObjectNode();
      status.set("scenario", sample.path("scenario"));
      status.set("raw", sample.path("raw"));
      status.set("sha256", sample.path("sha256"));
      try {
        text(sample, "scenario");
        verify(directory, sample);
        status.put("exit", 0);
      } catch (Exception e) {
        e.printStackTrace(System.err);
        status.put("exit", 1);
        status.put("error", e.toString());
        failed = true;
      }
      System.out.println(status);
    }
    if (failed) {
      System.exit(1);
    }
  }
}

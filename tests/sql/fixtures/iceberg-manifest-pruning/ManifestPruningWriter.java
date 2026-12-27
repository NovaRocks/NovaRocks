// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.IcebergBuild;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.transforms.Transform;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;

public final class ManifestPruningWriter {
    private static final String ICEBERG_VERSION = "1.12.0";
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final long MICROS_PER_SECOND = 1_000_000;

    private final RESTCatalog catalog;
    private final Namespace namespace;
    private final Map<String, Object> facts = new LinkedHashMap<>();

    ManifestPruningWriter(RESTCatalog catalog, String namespace) {
        this.catalog = catalog;
        this.namespace = Namespace.of(namespace);
    }

    Table create(String name, Type source, String transform, int width) {
        String column = source instanceof Types.TimestampType ? "ts" : "x";
        Schema schema = new Schema(Types.NestedField.required(1, column, source),
            Types.NestedField.required(2, "payload", Types.StringType.get()));
        var spec = PartitionSpec.builderFor(schema);
        switch (transform) {
            case "truncate" -> spec.truncate(column, width);
            case "bucket" -> spec.bucket(column, width);
            case "day" -> spec.day(column);
            case "hour" -> spec.hour(column);
            default -> throw new IllegalArgumentException(transform);
        }
        return catalog.createTable(TableIdentifier.of(namespace, name), schema, spec.build());
    }

    static LocalDateTime timestamp(long micros) {
        return LocalDateTime.ofInstant(Instant.ofEpochSecond(
            Math.floorDiv(micros, MICROS_PER_SECOND),
            Math.floorMod(micros, MICROS_PER_SECOND) * 1000), ZoneOffset.UTC);
    }

    @SuppressWarnings("unchecked")
    static Map<String, Object> append(Table table, Number value, String payload, Number expectedPartition)
          throws Exception {
        var source = table.schema().findType(1);
        var field = table.spec().fields().getFirst();
        var transform = (Transform<Number, Number>) field.transform();
        Number storedPartition = transform.bind(source).apply(value);
        if (!expectedPartition.equals(storedPartition)) {
            throw new AssertionError("Expected partition " + expectedPartition + " for "
                + value + ", found " + storedPartition);
        }
        PartitionData tuple = new PartitionData(table.spec().partitionType());
        tuple.set(0, storedPartition);
        String path = table.location() + "/data/" + UUID.randomUUID() + ".parquet";
        var row = GenericRecord.create(table.schema());
        row.set(0, source == Types.TimestampType.withoutZone()
            ? timestamp(value.longValue()) : value);
        row.set(1, payload);
        DataWriter<Record> writer = Parquet.writeData(table.io().newOutputFile(path))
            .forTable(table).withSpec(table.spec()).withPartition(tuple)
            .createWriterFunc(GenericParquetWriter::create).build();
        try (writer) {
            writer.write(row);
        }
        DataFile file = writer.toDataFile();
        table.newFastAppend().appendFile(file).commit();
        table.refresh();
        var snapshot = table.currentSnapshot();
        var added = snapshot.addedDataFiles(table.io()).iterator();
        if (!added.hasNext()) {
            throw new AssertionError("New snapshot has no added physical data file: " + snapshot.snapshotId());
        }
        DataFile actual = added.next();
        if (added.hasNext() || !actual.location().equals(file.location()) || actual.recordCount() != 1) {
            throw new AssertionError("Snapshot file identity differs from its single original writer file: "
                + actual.location() + " != " + file.location());
        }
        Number physical = (Number) actual.partition().get(0, expectedPartition.getClass());
        if (!expectedPartition.equals(physical) || actual.specId() != table.spec().specId()) {
            throw new AssertionError("Partition changed when manifest was read back: " + physical);
        }
        try (var in = table.io().newInputFile(actual.location()).newStream()) {
            var published = Map.of("path", actual.location(), "sha256", sha256(in),
                "bytes", actual.fileSizeInBytes(), "partition", physical,
                "manifest_list", snapshot.manifestListLocation(),
                "spec_id", actual.specId(), "schema_id", snapshot.schemaId());
            return Map.of("value", value, "payload", payload, "snapshot",
                snapshot.snapshotId(), "file", published);
        }
    }

    static String metadata(Table table) {
        return ((HasTableOperations) table).operations().current().metadataFileLocation();
    }

    void generate() throws Exception {
        catalog.createNamespace(namespace);
        var ts = Types.TimestampType.withoutZone();
        var ints = Types.IntegerType.get();
        var day = create("negative_day", ts, "day", 0);
        facts.put("negative_day", List.of(append(day, -86_400_500_000L, "needle", -2),
            append(day, 86_400_000_000L, "later", 1)));

        var wide = create("wide_integer", ints, "truncate", 1_500_000_000);
        facts.put("wide_integer", List.of(append(wide, 1_000_000_000, "needle", 1_294_967_296),
            append(wide, 200_000_000, "later", 0)));

        var minimum = create("minimum_integer", ints, "truncate", 10);
        facts.put("minimum_integer", List.of(append(minimum, Integer.MIN_VALUE, "needle", 2_147_483_646),
            append(minimum, 120, "later", 120)));

        var hour = create("wrapped_hour", ts, "hour", 0);
        facts.put("wrapped_hour", List.of(append(hour, 7_730_941_132_800_000_000L, "needle", Integer.MIN_VALUE),
            append(hour, 86_400_000_000L, "later", 24)));

        var bucketed = create("bucketed_integer", ints, "bucket", 16);
        facts.put("bucketed_integer", List.of(append(bucketed, 42, "needle", 14),
            append(bucketed, 34, "other_bucket", 3)));

        // 2026-05-03 09:00:00 and 08:30:00.
        var recent = create("recent_hour", ts, "hour", 0);
        facts.put("recent_hour", List.of(append(recent, 1_777_798_800_000_000L, "needle", 493_833),
            append(recent, 1_777_797_000_000_000L, "earlier", 493_832)));

        // 1969-12-31 00:00:00.999999 and 12:00:00. Iceberg Java 1.12.0 subtracts one day too
        // many from the first value. A release with the fix fails the partition check in append;
        // then write partition -2 explicitly instead of taking it from the transform.
        var fraction = create("fractional_negative_day", ts, "day", 0);
        facts.put("fractional_negative_day", List.of(append(fraction, -86_399_000_001L, "needle", -2),
            append(fraction, -43_200_000_000L, "noon", -1)));

        var mixed = create("promoted_integer", ints, "truncate", 1_500_000_000);
        var old = append(mixed, 1_000_000_000, "old_int", 1_294_967_296);
        String original = metadata(mixed);
        var oldId = TableIdentifier.of(namespace, "promoted_before_evolution");
        if (!metadata(catalog.registerTable(oldId, original)).equals(original)) {
            throw new AssertionError("Old table registration changed original metadata");
        }
        mixed.updateSchema().updateColumn("x", Types.LongType.get()).commit();
        mixed.refresh();
        var appended = append(mixed, 1_000_000_000L, "new_long", 0L);
        facts.put("promoted_integer", List.of(old, appended));
        facts.put("promoted_old_metadata", original);
        facts.put("promoted_current_metadata", metadata(mixed));
    }

    static String required(String name) {
        String value = System.getenv(name);
        if (value == null || value.isEmpty()) {
            throw new IllegalArgumentException("Fixture environment omits " + name);
        }
        return value;
    }

    static String sha256(InputStream input) throws Exception {
        var digest = MessageDigest.getInstance("SHA-256");
        new DigestInputStream(input, digest).transferTo(java.io.OutputStream.nullOutputStream());
        return HexFormat.of().formatHex(digest.digest());
    }

    static Map<String, String> jar(Class<?> loaded) throws Exception {
        var location = Path.of(loaded.getProtectionDomain().getCodeSource().getLocation().toURI());
        if (!Files.isRegularFile(location) || !location.getFileName().toString().endsWith("-" + ICEBERG_VERSION + ".jar")) {
            throw new IllegalStateException("Unexpected Iceberg class source for " + loaded.getName() + ": " + location);
        }
        try (var file = Files.newInputStream(location)) {
            return Map.of("path", location.toString(), "sha256", sha256(file));
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 2 || !args[0].matches("[a-z][a-z0-9_]+")) {
            throw new IllegalArgumentException("Expected the owned namespace and a receipt output path");
        }
        if (!ICEBERG_VERSION.equals(IcebergBuild.version())) {
            throw new IllegalStateException("Unexpected Iceberg runtime: " + IcebergBuild.fullVersion());
        }
        var props = new HashMap<String, String>();
        props.put("uri", required("FIXTURE_ICEBERG_REST_URI"));
        props.put("warehouse", required("FIXTURE_ICEBERG_WAREHOUSE"));
        props.put("io-impl", "org.apache.iceberg.aws.s3.S3FileIO");
        props.put("s3.endpoint", required("FIXTURE_S3_ENDPOINT"));
        props.put("s3.access-key-id", required("FIXTURE_S3_ACCESS"));
        props.put("s3.secret-access-key", required("FIXTURE_S3_SECRET"));
        props.put("s3.path-style-access", "true");
        props.put("client.region", "us-east-1");
        try (var catalog = new RESTCatalog()) {
            catalog.initialize("iceberg", props);
            var fixture = new ManifestPruningWriter(catalog, args[0]);
            fixture.generate();
            var classes = List.of(Table.class, IcebergBuild.class, RESTCatalog.class,
                Parquet.class, GenericRecord.class, org.apache.iceberg.aws.s3.S3FileIO.class);
            var jars = new LinkedHashMap<String, Map<String, String>>();
            for (var loaded : classes) {
                jars.put(loaded.getName(), jar(loaded));
            }
            JSON.writerWithDefaultPrettyPrinter().writeValue(Path.of(args[1]).toFile(),
                Map.of("iceberg", IcebergBuild.fullVersion(), "java", System.getProperty("java.version"),
                    "class_sources", jars, "namespace", args[0], "fixtures", fixture.facts));
        }
    }
}

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

import com.google.inject.Inject;
import com.google.inject.Module;
import io.trino.metadata.CatalogManager;
import io.trino.metadata.SessionPropertyManager;
import io.trino.server.Server;
import io.trino.spi.catalog.CatalogName;
import io.trino.spi.session.PropertyMetadata;

import java.io.FileDescriptor;
import java.io.FileOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.function.BiConsumer;

public final class ObserveSessions extends Server
{
    private static final String CATALOG = "cfgprobe";
    // Airlift routes System.out into logging during Bootstrap initialization.
    private static final PrintStream OUTPUT = new PrintStream(
            new FileOutputStream(FileDescriptor.out), true, StandardCharsets.UTF_8);

    @Override
    protected Iterable<? extends Module> getAdditionalModules()
    {
        return List.of(binder -> binder.bind(SessionCapture.class).asEagerSingleton());
    }

    private static final class SessionCapture
    {
        @Inject
        SessionCapture(SessionPropertyManager properties, CatalogManager catalogs)
        {
            if (!Boolean.getBoolean("inventory.catalog")) {
                describe("system", properties.getSystemSessionPropertiesMetadata(), properties::validateSystemSessionProperty);
                OUTPUT.println("SESSION_DONE");
                System.exit(0);
            }
            // Catalog registration is part of the real Server startup, after
            // Guice initialization and plugin loading. Observe its actual handle.
            Thread.ofPlatform().daemon().start(() -> {
                try {
                    while (true) {
                        var catalog = catalogs.getCatalog(new CatalogName(CATALOG));
                        if (catalog.isPresent()) {
                            var handle = catalog.orElseThrow().getCatalogHandle();
                            var metadata = properties.getConnectionSessionPropertiesMetadata(handle);
                            describe(System.getProperty("inventory.plugin"), metadata,
                                    (name, value) -> properties.validateCatalogSessionProperty(CATALOG, handle, name, value));
                            OUTPUT.println("SESSION_DONE");
                            System.exit(0);
                        }
                        Thread.sleep(25);
                    }
                }
                catch (Exception error) {
                    error.printStackTrace(System.err);
                    System.exit(2);
                }
            });
        }
    }

    private static void describe(String scope, Set<PropertyMetadata<?>> metadata, BiConsumer<String, String> validate)
    {
        if (metadata.isEmpty()) {
            throw new IllegalStateException("Empty session property inventory: " + scope);
        }
        metadata.stream().sorted(Comparator.comparing(PropertyMetadata::getName)).forEach(property -> {
            String name = property.getName();
            String sqlType = property.getSqlType().getDisplayName();
            Class<?> javaType = property.getJavaType();
            List<String> members = javaType.isEnum()
                    ? Arrays.stream(javaType.getEnumConstants()).map(member -> ((Enum<?>) member).name()).toList()
                    : List.of();
            OUTPUT.printf("SESSION_PROPERTY\t%s\t%s\t%s\t%s\t%s\t%s\t%s%n",
                    scope, name, sqlType, javaType.getSimpleName(), property.isHidden(), encoded(String.join(",", members)), encoded(property.getDescription()));
            if (Boolean.getBoolean("inventory.defaults")) {
                Object value = property.getDefaultValue();
                OUTPUT.printf("SESSION_DEFAULT\t%s\t%s\t%s%n", scope, name,
                        value == null ? "-" : encoded(value.toString()));
            }
            var values = new ArrayList<>(samples(sqlType, javaType.getSimpleName()));
            values.addAll(members);
            members.stream().map(value -> value.toLowerCase(Locale.ROOT)).forEach(values::add);
            for (String sample : values) {
                boolean accepted;
                try {
                    validate.accept(name, sample);
                    accepted = true;
                }
                catch (RuntimeException error) {
                    accepted = false;
                }
                OUTPUT.printf("SESSION_VALUE\t%s\t%s\t%s\t%s%n", scope, name, encoded(sample), accepted);
            }
        });
    }

    private static List<String> samples(String sqlType, String javaType)
    {
        return switch (sqlType) {
            case "boolean" -> List.of("false", "true");
            case "integer", "bigint" -> List.of("-1", "0", "1", "2", "3", "4", "7", "8", "31", "32", "61", "62", "63",
                    "99", "100", "101", "126", "127", "128", "999", "1000", "1001", "65536", "65537", "200000", "200001", "2147483647", "2147483648");
            case "double" -> List.of("-1.0", "0.0", "0.5", "1.0", "1.0001", "2.0", "3.0", "100.0", "NaN", "Infinity", "-Infinity");
            case "array(varchar)" -> List.of("[]", "[null]", "[\"user1\"]", "[\"\"]", "[\"user1\",\"user1\"]", "[42]", "not-json");
            case "varchar" -> switch (javaType) {
                case "Duration" -> List.of("0s", "1ms", "500us", "1s", "1m", "1h", "1d", "-1s", "1", "nonsense", "1e25d");
                case "DataSize" -> List.of("0B", "1B", "1kB", "8kB", "1MB", "8MB", "15MB", "16MB", "128MB", "1GB", "1TB", "-1B", "1", "nonsense", "9EB");
                default -> List.of("", "nonsense", "UTC", "Europe/Warsaw");
            };
            default -> throw new IllegalStateException("Unrepresented session property SQL type: " + sqlType);
        };
    }

    private static String encoded(String text)
    {
        return Base64.getEncoder().encodeToString(text.getBytes(StandardCharsets.UTF_8));
    }

    public static void main(String[] args)
    {
        new ObserveSessions().start("484");
    }
}

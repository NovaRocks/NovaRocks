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

import io.airlift.configuration.ConfigurationLoader;
import io.trino.spi.connector.ConnectorContext;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;

public final class ObservePlugin
{
    public static void main(String[] args)
            throws Exception
    {
        Map<String, String> properties = ConfigurationLoader.loadPropertiesFrom(args[0]);
        boolean coordinator = args[1].equals("coordinator");
        String plugin = args[2];
        try (var loader = ReferenceLoader.open(plugin)) {
            Object observer = loader.loadClass("ObserveBinding").getConstructor().newInstance();
            var context = context(ConnectorContext.class, coordinator);
            try {
                switch (plugin) {
                    case "iceberg" -> {
                        var factory = loader.loadClass("io.trino.plugin.iceberg.IcebergConnectorFactory");
                        var module = loader.loadClass("com.google.inject.Module");
                        var create = factory.getMethod("createConnector", String.class, Map.class, ConnectorContext.class, module, Optional.class);
                        create.invoke(null, "cfgprobe", properties, context, observer, Optional.empty());
                    }
                    case "hive" -> {
                        var factory = loader.loadClass("io.trino.plugin.hive.HiveConnectorFactory");
                        var create = factory.getMethod("createConnector", String.class, Map.class, ConnectorContext.class,
                                Supplier.class, Optional.class, boolean.class, Optional.class);
                        create.invoke(null, "cfgprobe", properties, context, (Supplier<?>) () -> observer,
                                Optional.empty(), false, Optional.empty());
                    }
                    default -> throw new IllegalArgumentException("Unsupported plugin: " + plugin);
                }
                throw new IllegalStateException("Configuration stop property did not prevent connector startup");
            }
            catch (InvocationTargetException failure) {
                // The cause's configuration error types belong to the plugin classloader.
                failure.getCause().printStackTrace(System.err);
                System.exit(1);
            }
        }
    }

    private static Object context(Class<?> type, boolean coordinator)
    {
        return Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, (proxy, method, args) -> {
            if (method.getDeclaringClass() == Object.class) {
                return switch (method.getName()) {
                    case "toString" -> type.getSimpleName() + " inventory input";
                    case "hashCode" -> System.identityHashCode(proxy);
                    case "equals" -> proxy == args[0];
                    default -> throw new IllegalStateException(method.toString());
                };
            }
            return switch (method.getName()) {
                case "getVersion", "getSpiVersion" -> "484";
                case "isCoordinator" -> coordinator;
                default -> context(method.getReturnType(), coordinator);
            };
        });
    }
}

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

import io.airlift.configuration.ConfigSecuritySensitive;
import io.airlift.configuration.ConfigurationMetadata;
import io.airlift.configuration.ConfigurationMetadata.InjectionPointMetaData;
import io.airlift.configuration.DefunctConfig;

import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Base64;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public final class ExtractMetadata
{
    public static void main(String[] args)
            throws Exception
    {
        for (String className : Files.readAllLines(Path.of(args[0]))) {
            Class<?> config = Class.forName(className);
            var metadata = ConfigurationMetadata.getValidConfigurationMetadata(config);
            for (var attribute : metadata.getAttributes().values()) {
                var current = attribute.getInjectionPoint();
                write(config, attribute.getGetter(), "canonical", current, current, attribute.isSecuritySensitive(), attribute.getDescription());
                for (var legacy : attribute.getLegacyInjectionPoints()) {
                    write(config, attribute.getGetter(), "legacy", legacy, current, attribute.isSecuritySensitive(), attribute.getDescription());
                }
            }
            var defunct = config.getAnnotation(DefunctConfig.class);
            if (defunct != null) {
                for (String property : defunct.value()) {
                    System.out.println(String.join("\t", "CFG_KEY", className, "defunct", property, "", "false", "false", "", "", ""));
                }
            }
        }
    }

    private static void write(Class<?> config, Method getter, String kind, InjectionPointMetaData point, InjectionPointMetaData current, boolean sensitive, String description)
    {
        Method setter = point.getSetter();
        String independentSetter = setter.equals(current.getSetter()) ? "" : setter.getName();
        boolean securitySensitive = sensitive || setter.isAnnotationPresent(ConfigSecuritySensitive.class);
        String constraints = Stream.of(getter, setter)
                .flatMap(method -> Arrays.stream(method.getAnnotations()))
                .filter(annotation -> annotation.annotationType().isAnnotationPresent(jakarta.validation.Constraint.class))
                .map(Object::toString)
                .sorted()
                .collect(Collectors.joining("\n"));
        System.out.println(String.join("\t", "CFG_KEY", config.getName(), kind, point.getProperty(), current.getProperty(),
                Boolean.toString(securitySensitive), Boolean.toString(setter.isAnnotationPresent(Deprecated.class)),
                independentSetter, setter.getName(), encode(description),
                setter.getGenericParameterTypes()[0].getTypeName(), encode(constraints)));
    }

    private static String encode(String value)
    {
        return value == null ? "" : Base64.getEncoder().encodeToString(value.getBytes(StandardCharsets.UTF_8));
    }
}

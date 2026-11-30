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

import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.Map;
import java.util.TreeMap;

public final class ReadProperties
{
    public static void main(String[] args)
            throws Exception
    {
        if (args.length == 1) {
            print(ConfigurationLoader.loadPropertiesFrom(args[0]));
        }
        else {
            var properties = new TreeMap<String, String>();
            for (String key : System.getProperties().stringPropertyNames()) {
                if (key.startsWith("cfg.") || key.equals("node.data-dir")) {
                    properties.put(key, System.getProperty(key));
                }
            }
            print(properties);
        }
    }

    private static void print(Map<String, String> properties)
    {
        for (var entry : new TreeMap<>(properties).entrySet()) {
            System.out.println(String.join("\t", "CFG_PROPERTY", entry.getKey(),
                    HexFormat.of().formatHex(entry.getValue().getBytes(StandardCharsets.UTF_8))));
        }
    }
}

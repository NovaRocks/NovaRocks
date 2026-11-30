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

import java.lang.reflect.InvocationTargetException;

public final class IcebergMetadata
{
    public static void main(String[] args)
            throws Exception
    {
        try (var loader = IcebergReferenceLoader.open()) {
            var extractor = loader.loadClass("ExtractMetadata");
            try {
                extractor.getMethod("main", String[].class).invoke(null, (Object) args);
            }
            catch (InvocationTargetException error) {
                error.getCause().printStackTrace(System.err);
                System.exit(1);
            }
        }
    }
}

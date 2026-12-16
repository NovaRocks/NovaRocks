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


import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.Executors;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;

/** Test-only TLS edge. Only the fixed FE upstream receives Trino requests. */
class TrustedEdge {
    static final Set<String> HOP = Set.of("connection", "content-length", "transfer-encoding",
            "host", "upgrade", "expect", "keep-alive", "proxy-authorization", "te", "trailer");

    public static void main(String[] args) throws Exception {
        var password = Files.readString(Path.of("/probe/password")).toCharArray();
        var store = KeyStore.getInstance("PKCS12");
        try (var in = Files.newInputStream(Path.of("/probe/edge.p12"))) {
            store.load(in, password);
        }
        var keys = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        keys.init(store, password);
        var tls = SSLContext.getInstance("TLS");
        tls.init(keys.getKeyManagers(), null, null);
        var edge = HttpsServer.create(new InetSocketAddress(8443), 0);
        edge.setHttpsConfigurator(new HttpsConfigurator(tls));
        edge.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        var client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
        var upstream = "http://fe.test:" + Integer.parseInt(args[0]);
        edge.createContext("/", exchange -> {
            try (exchange) {
                String path = exchange.getRequestURI().toASCIIString();
                if (path.startsWith("/lake/")) path = path.substring(5);
                if (!path.startsWith("/v1/")) {
                    exchange.sendResponseHeaders(404, -1);
                    return;
                }
                var request = HttpRequest.newBuilder(URI.create(upstream + path));
                exchange.getRequestHeaders().forEach((key, values) -> {
                    String name = key.toLowerCase(Locale.ROOT);
                    if (!HOP.contains(name) && !name.equals("forwarded") && !name.startsWith("x-forwarded-")) {
                        values.forEach(value -> request.header(key, value));
                    }
                });
                request.header("X-Forwarded-Host", "auth.test:8443")
                        .header("X-Forwarded-Proto", "https")
                        .header("X-Forwarded-Prefix", "/lake");
                var method = exchange.getRequestMethod();
                var body = exchange.getRequestBody().readAllBytes();
                request.method(method, HttpRequest.BodyPublishers.ofByteArray(body));
                var response = client.send(request.build(), HttpResponse.BodyHandlers.ofByteArray());
                response.headers().map().forEach((key, values) -> {
                    if (!HOP.contains(key.toLowerCase(Locale.ROOT))) {
                        values.forEach(value -> exchange.getResponseHeaders().add(key, value));
                    }
                });
                int size = response.body().length;
                exchange.sendResponseHeaders(response.statusCode(), size == 0 ? -1 : size);
                if (size != 0) exchange.getResponseBody().write(response.body());
            }
            catch (InterruptedException stopped) {
                Thread.currentThread().interrupt();
            }
        });
        edge.start();
        System.out.println("EDGE_READY");
    }
}

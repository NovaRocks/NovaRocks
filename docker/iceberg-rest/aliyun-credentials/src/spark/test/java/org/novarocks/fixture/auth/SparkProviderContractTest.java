// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

package org.novarocks.fixture.auth;

import static org.novarocks.fixture.auth.ProviderContractTest.check;

import com.amazonaws.auth.AWSSessionCredentials;
import org.novarocks.fixture.auth.ProviderContractTest.RotatingProvider;

/** Exercise Hadoop S3A's AWS SDK v1 bridge in the Spark image. */
public final class SparkProviderContractTest {
  public static void main(String[] args) {
    RotatingProvider officialV1 = new RotatingProvider();
    try (AliyunEcsV1CredentialsProvider adapter =
        new AliyunEcsV1CredentialsProvider(new AliyunEcsSource(officialV1))) {
      for (int generation = 1; generation <= 2; generation++) {
        AWSSessionCredentials value = (AWSSessionCredentials) adapter.getCredentials();
        check(value.getAWSAccessKeyId().equals("id-" + generation), "AWSv1 key generation");
        check(value.getAWSSecretKey().equals("secret-" + generation), "AWSv1 secret generation");
        check(value.getSessionToken().equals("token-" + generation), "AWSv1 token generation");
      }
    }
    check(officialV1.fetches == 2, "AWSv1 must delegate renewal to the official provider");
    System.out.println("Spark ECS provider contracts passed");
  }
}

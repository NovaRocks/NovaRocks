#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# Regenerate the test-only certificate stores beside this script. The checked-in
# files came from OpenSSL 3.6.3 and keytool 21.0.10. Their keys protect nothing.
set -euo pipefail
cd "$(dirname "$0")"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
password=store-secret
ec=(-newkey ec -pkeyopt ec_paramgen_curve:P-256 -noenc)
san=(-addext subjectAltName=DNS:directory.test)
long=(-days 36500)
rm -f ./*.pem ./*.jks ./*.p12

# Directory servers: certificate followed by its key.
server() { # name, then `openssl req` arguments
  local name=$1
  shift
  openssl req -x509 "${ec[@]}" -keyout "$work/$name.key" -out "$work/$name.crt" "$@"
  cat "$work/$name.crt" "$work/$name.key" >"$name.pem"
}
# OpenSSL marks a self-signed certificate as a CA by default.
server self-signed -subj /CN=self-signed "${san[@]}" "${long[@]}"
server expired-server -subj /CN=expired-server "${san[@]}" \
  -not_before 20000101000000Z -not_after 20010101000000Z
server cn-only -subj /CN=directory.test "${long[@]}"
server ca -subj /CN=test-ca "${long[@]}"
server issued -subj /CN=issued "${san[@]}" -addext basicConstraints=CA:FALSE \
  -CA "$work/ca.crt" -CAkey "$work/ca.key" "${long[@]}"

# PEM client identities.
client() { # name, validity arguments
  local name=$1
  shift
  openssl req -x509 "${ec[@]}" -subj "/CN=$name" -keyout "$work/$name.key" \
    -addext basicConstraints=CA:FALSE -out "$work/$name.crt" "$@"
  cat "$work/$name.crt" "$work/$name.key" >"$name.pem"
}
client client "${long[@]}"
client expired-client -not_before 20000101000000Z -not_after 20010101000000Z
client future-client -not_before 21000101000000Z -not_after 21010101000000Z
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-521 -noenc -subj /CN=p521 \
  -keyout "$work/p521.key" -out "$work/p521.crt" "${long[@]}"
cat "$work/p521.crt" "$work/p521.key" >p521.pem
# The key precedes an unrelated certificate and its own one. Omit the public key.
openssl ec -in "$work/client.key" -no_public -out "$work/private-only.key"
{
  openssl pkcs8 -topk8 -in "$work/private-only.key" -passout "pass:$password"
  cat "$work/ca.crt" "$work/client.crt"
} >encrypted.pem
{
  cat "$work/client.crt"
  openssl pkcs8 -topk8 -v1 PBE-SHA1-3DES -in "$work/client.key" -passout "pass:$password"
} >legacy-encrypted.pem

# PKCS#12 from OpenSSL. Its certificates have no Java trust attribute.
export_p12=(openssl pkcs12 -export -passout "pass:$password")
"${export_p12[@]}" -inkey "$work/client.key" -in "$work/client.crt" -name client -out openssl.p12
"${export_p12[@]}" -legacy -inkey "$work/client.key" -in "$work/client.crt" -name client \
  -out openssl-legacy.p12
"${export_p12[@]}" -nokeys -in "$work/ca.crt" -out untrusted.p12

# Java stores: two private keys and one trusted certificate. keytool omits the
# public key from an EC private key.
java_store() { # type, file, EC curve
  local store=(-storetype "$1" -keystore "$2" -storepass "$password")
  local key=(-keypass "$password" -validity 36500)
  keytool -genkeypair "${store[@]}" -alias rsa -keyalg RSA -keysize 2048 \
    -dname CN=java-rsa "${key[@]}"
  keytool -genkeypair "${store[@]}" -alias ec -keyalg EC -groupname "$3" \
    -dname CN=java-ec "${key[@]}"
  keytool -importcert -noprompt "${store[@]}" -alias ca -file "$work/ca.crt"
}
java_store JKS java.jks secp256r1
java_store PKCS12 java.p12 secp384r1
# A trust store whose certificates are readable without a password.
keytool -J-Dkeystore.pkcs12.certProtectionAlgorithm=NONE -importcert -noprompt \
  -storetype PKCS12 -keystore unencrypted.p12 -storepass "$password" -alias ca \
  -file "$work/ca.crt"
chmod 644 ./*.pem ./*.jks ./*.p12

# PostgreSQL replication with the PCC-built OpenSSL provider

PCC-P1-SOURCE-TLS passed on macOS arm64 on 2026-12-19 UTC. This was a
local test of the client sources at d8c25c3 and the verification scripts
in this commit. The [previous run](2026-12-19-native-verify-full.md) used
an externally compiled provider.

| Input or output | Identity |
| --- | --- |
| PCC_CHECKOUT | 11f92ecd17f6739a1cdfd1af9ae1934c84592ae3, pcc0 on CPython 3.15.0, self backend |
| PCC_GATEWAY_CHECKOUT | 9d1a5abfef3d334a877106a7fbdd14b98a9e6c1a |
| Provider source SHA-256 | 153ccefcb98344326b020fb9ab489a610ba0f4858eeb229b34b585cf42b8d2f3 |
| Provider image SHA-256 | 4ea3be8d33be90a3d00fb6964e9115353f01d36ad1135dec14a780e2db280b2f |
| Native client SHA-256 | 84309b3ab84f1da25052c8b79c0f9a6d3a2f4b1df47e3659bf399e0d68ec3817 |
| Reference | CPython 3.14.7 and PostgreSQL 15.20 with wal2json in Docker |

With no prebuilt provider, pin or OpenSSL prefix in the environment,
`bash scripts/pcc_native_verify.sh --auth scram --sslmode verify-full`
compiled 938 libcrypto units and 94 libssl units from PCC's
`projects/openssl-3.4.1` plus the gateway's `openssl_provider.c`.
Perl and Make prepared generated source and the build plan. PCC compiled
and linked the C sources with external tools disabled. The test uses
OpenSSL's no-assembly, no-threads configuration. The provider build took
253.125 s with a 2,193,948,672-byte process-tree peak. Both Mach-O images
load only libSystem directly. The provider's own install name is an
LC_ID_DYLIB entry. The client verifies the provider digest before loading
it. The system certificate tool only creates the short-lived test CA and
server certificate.

The reference and native sessions both reported
`auth=scram-sha-256 tls=on` and `replication stream: tls=true`.
Insert, update and delete arrived in order. Each client confirmed its own
flush position (CPython 1602730, native 160BED8). Output matched after LSN
normalization with the native PATH set to /nonexistent. Fresh connections
with an unrelated CA and a mismatched DNS SAN each raised
`SSLCertVerificationError` on both clients. Connecting by IP was rejected
by both. The provider v1 DNS-only contract rejects the literal at setup
with `SSLError`, whereas CPython reports an IP certificate mismatch.

The result covers verified DNS identities on this local target. It does
not qualify IP SAN support, a multithreaded OpenSSL build, a pcc1 build,
other TLS platforms or a release.

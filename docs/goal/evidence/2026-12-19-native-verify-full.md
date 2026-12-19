# Native SCRAM replication with verified TLS

PCC-P2-NATIVE-TLS ran on macOS arm64 with local, unpublished revisions.
The application used the reader and verification program at 29b9ec2 and the
provider selection in this commit. The earlier [native stream result](2026-12-18-pcc-native-stream.md)
records the missing upgrade.

| Component | Identity |
| --- | --- |
| Compiler | pcc 2f83577e00237fc4e5173f7e11be77d85c10fdaa, host pcc0 under CPython 3.15.0, self backend |
| Gateway | pcc-gateway 79b4c5f69b6202fa6f682a6f4558121375be3cfd, v1 client provider with explicit no-ALPN capability |
| TLS engine | External OpenSSL 3.6.4, gateway Makefile with host cc |
| Provider SHA-256 | d388648ddcc78de57a9228ca4df54e2bac6a64cdb67a3f258bc28bcffa791be6 |
| Native program SHA-256 | 520900bdf6446127efb48c94e4e08bf080678605f1fe3e161082dc46e177f1c8 |
| Reference and database | CPython 3.14.7, Docker PostgreSQL 15.20 arm64 with wal2json |

Set PCC_CHECKOUT and PCC_GATEWAY_CHECKOUT to the revisions above, then
select OpenSSL 3 with PCC_OPENSSL_PREFIX. The Mach-O arm64 executable linked
only libSystem directly. At run time it verified the pinned provider digest
and loaded the provider dynamically. The provider borrowed the established
nonblocking socket after SSLRequest. The reader used the same start_tls call
on both runtimes.

- `bash scripts/pcc_native_verify.sh --auth scram --sslmode verify-full` passed
  with both a newly built test provider and a prebuilt provider pinned by
  PCC_TLS_PROVIDER_LIBRARY and PCC_TLS_PROVIDER_SHA256. Each run used a new
  CA and a localhost DNS SAN. PostgreSQL reported tls=on for the administrative
  session and tls=true for the replication stream. Both clients authenticated
  with SCRAM-SHA-256 and received insert, update and delete exactly in order.
  Each client's confirmed_flush_lsn equaled its flush_lsn (native 160BED8,
  CPython 1602730). The normalized output matched.
- The same binary passed `--auth trust --sslmode disable` and
  `--auth scram --sslmode disable` with no provider configured.
- `.venv/bin/python -m pytest -xq tests/` passed 129 tests. Verification
  containers were removed.

This verifies the local host-compiled client. Native pcc1 compilation,
Linux/Windows execution, CI, published dependencies and a TLS soak remain
outside this check.

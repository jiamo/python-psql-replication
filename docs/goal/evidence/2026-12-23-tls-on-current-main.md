# Native verified TLS on published PCC and gateway main

The native TLS rows passed on 2026-12-19 with compiler and gateway commits
that never reached either `main`. On 2026-12-23 UTC those commits were
ported onto the current public heads and the gates were run again on
macOS arm64. The client sources were unchanged at
`6601179fec6b21f5be32744782934a8b37793592`.

| Repository | Base (`origin/main`) | Local branch `pgwire/start-tls-main` |
| --- | --- | --- |
| pcc | `9202a104a` | `a56b3ba2e` asyncio `start_tls` with a pinned provider, `0263ec544` OpenSSL C layouts |
| pcc-gateway | `ee8adf9` | `2a7af59` verified client TLS, `5079f27` provider ABI gate, `b3cc15e` PCC-built OpenSSL provider |

The original commits remain on the unchanged `pgwire/start-tls` branches.
Two conflicts were resolved in pcc.

- `specs/features/python.json`: main's rows were kept and the
  `library.asyncio.streams` chapter, the two TLS feature rows and three
  diagnostics were appended. Their source hashes match the merged files.
- `c_codegen.py`: main already classified bit-field subscripts with
  `_infer_operand_ir_type`, so the ported helper was dropped. The layout
  test still indexes an array with a bit-field.

## PCC and gateway checks

| Command | Result |
| --- | --- |
| pcc: `pytest -n 0 tests/c/test_owned_openssl_layout.py tests/python/test_native_asyncio_start_tls.py tests/test_language_feature_ledger.py` | 135 passed, 1 deselected |
| pcc: `pytest -n 2` on the three native asyncio test files | 29 passed in 565.62 s |
| pcc: `pytest -n 0 -m integration tests/python/test_native_asyncio_start_tls.py` with the provider below | 1 passed in 26.38 s. Native output matched CPython for a valid upgrade, a mismatched name and an untrusted CA. The native client also covered shutdown timeout, handshake timeout, cancellation and a wrong provider digest. |
| gateway: `uv run pytest tests/test_gateway_tls_client.py tests/test_owned_openssl_plan.py tests/test_gateway_tls_provider.py` | 78 passed. The host-cc provider probe and the pcc1 provider ABI fixture are integration tests and were not run. |

`scripts/language_feature_ledger.py --verify-files` stops at
`python.pcc.observed-fd-wait` because `pcc/virtual_thread.py` no longer
matches its recorded hash. That mismatch is already present on
`origin/main` `9202a104a`, which this port does not touch.

## Replication gates

The client and reference matched those of the earlier runs: CPython 3.14.7
and Docker PostgreSQL 15.20 with wal2json. `PCC_CHECKOUT` and
`PCC_GATEWAY_CHECKOUT` named the two branches above. No prebuilt provider,
pin or OpenSSL prefix was set.

| Command | Result |
| --- | --- |
| `bash scripts/pcc_native_verify.sh --auth scram --sslmode verify-full` | PASS. Both sessions used TLS and SCRAM-SHA-256. The flush LSN was confirmed (CPython 1602730, native 160BED8). |
| `bash scripts/pcc_native_verify.sh --auth scram` | PASS, plaintext, same binary |
| `bash scripts/pcc_native_verify.sh --auth trust` | PASS, plaintext, same binary |

| Artifact | Identity |
| --- | --- |
| Native client | SHA-256 `2d2faf2933a5f00f1f6a3ed5a7422fb55d23e4d6750fffa622c7b3d3c4ccf8eb`, compiled in 42 s at 1.35 GiB peak, loads only libSystem |
| Provider source | SHA-256 `153ccefcb98344326b020fb9ab489a610ba0f4858eeb229b34b585cf42b8d2f3`, same as on 2026-12-19 |
| Provider image | SHA-256 `3d70a7066e779c06cb764ce3cef10c306f66ea6cb2e4663bd99960cce06b9ada`, loads only libSystem besides its own install name |

PCC compiled 1,033 OpenSSL 3.4.1 units (938 libcrypto, 94 libssl) and the
gateway provider with external tools disabled. The provider build took
424.45 s with a 2,012,692,480-byte process-tree peak.

## Published revisions

The commits were published on 2026-12-23 UTC. The gateway commits kept
their SHAs: `ee8adf9..b3cc15e`. pcc was rebased twice onto a moving main.
The 26 intervening commits touched none of the ported files, and the TLS
ledger hashes still match. pcc published `bf0d0f067..c0a8f0334`, with
`e133cfe73` for asyncio `start_tls` and `c0a8f0334` for the OpenSSL C
layouts.

The checks were repeated on published pcc
`c0a8f0334dbfb48519674eed1172934183dcf6e0` and gateway
`b3cc15e3662edd57a2919dae28e60e173f5221af`.

| Command | Result |
| --- | --- |
| `bash scripts/pcc_native_verify.sh --auth scram --sslmode verify-full` | PASS. Both sessions used TLS and SCRAM-SHA-256. The flush LSN was confirmed (CPython 1602730, native 160BED8). |
| `bash scripts/pcc_native_verify.sh --auth scram` | PASS, plaintext, same binary |
| `bash scripts/pcc_native_verify.sh --auth trust` | PASS, plaintext, same binary |
| pcc: `pytest -n 0 -m integration tests/python/test_native_asyncio_start_tls.py` with this provider | 1 passed in 277.19 s, including the runtime rebuild for the new revision |

| Artifact | Identity |
| --- | --- |
| Native client | SHA-256 `7f83dd6578434fbfc65aeffe93cbbcae8eef32316dc1c21cc2c60a60f99a5267`, compiled in 291 s at 2.75 GiB peak including the runtime rebuild, loads only libSystem |
| Provider source | SHA-256 `153ccefcb98344326b020fb9ab489a610ba0f4858eeb229b34b585cf42b8d2f3` |
| Provider image | SHA-256 `c4b3e5388297b037bc7f563b68b805a08a55a4caf9ed4237f4760a3a47012a96`, loads only libSystem besides its own install name |

The provider build compiled the same 1,033 units in 468.60 s with a
2,205,073,408-byte process-tree peak. The asyncio test files were not
rerun on the published revision.

## Remaining

- These checks ran on macOS arm64 only. Linux and Windows TLS execution,
  pcc1 compilation of the client and a TLS soak have not been run.

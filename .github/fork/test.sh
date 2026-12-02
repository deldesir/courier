#!/bin/sh
# The fork's tests in the mode the fork is deployed in ("nanoRP"): no DynamoDB and no object store. Run by
# .github/workflows/fork.yml; runs anywhere the suite's "postgres" and "valkey" hosts resolve.
#
# COURIER_TEST_NANORP makes the test helpers that reach those services skip or do nothing.
#
# The packages are the ones the fork has been tested with so far, not the whole tree: the WhatsApp bridge
# handler, the models and the runtime. They share one database and one Valkey database, so they run one at a time.
#
# TestModelsSuite drives DynamoDB directly rather than through the runtime's gates: with the service off it
# dereferences nil, and the panic takes the rest of its package's tests down with it. It is skipped by name.
# Anything else that fails is worth a look.
set -u

export COURIER_TEST_NANORP=1
status=0

# Three status tests of upstream v26.3.88 read the history store directly through a test helper, the same way.
go test -count=1 -p=1 -skip '^TestModelsSuite$|^TestWriteStatusUpdatesPartReportByUUID$|^TestWriteStatusUpdatesSegments$|^TestWriteStatusUpdatesSinglePart$' ./handlers/wuzapi/... ./core/models/... ./runtime/... || status=1

# The mode of a deployment with the store on: DynamoDB on (a DynamoDB-compatible server at the suite's "dynamodb"
# host), S3 still off. The same packages; the tests that read the store run here. TestModelsSuite drives the
# services directly, S3 among them, and dereferences nil with S3 off: skipped here as above.
COURIER_TEST_STORE=1 go test -count=1 -p=1 -skip '^TestModelsSuite$' ./handlers/wuzapi/... ./core/models/... ./runtime/... || status=1
exit $status

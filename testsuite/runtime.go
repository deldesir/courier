package testsuite

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"path"
	goruntime "runtime"
	"sync"
	"testing"

	"github.com/nyaruka/courier/v26/core/models"
	"github.com/nyaruka/courier/v26/runtime"
	"github.com/nyaruka/gocommon/aws/dynamo/dyntest"
	"github.com/nyaruka/gocommon/centrifugo"
	"github.com/nyaruka/vkutil/assertvk"
	"github.com/stretchr/testify/require"
)

// testdataPath returns the absolute path of a file in this package's testdata directory. Paths are resolved relative
// to this source file rather than the module being tested, so that they also work from modules importing this package.
func testdataPath(file string) string {
	_, thisFile, _, _ := goruntime.Caller(0)
	return path.Join(path.Dir(thisFile), "testdata", file)
}

// NanoRP returns whether the suite is running against Postgres and Valkey alone, with DynamoDB and S3 switched off
// the way a nanoRP deployment switches them off - so channel logs and history aren't persisted, and attachments are
// saved to a local directory. It's selected by setting COURIER_TEST_NANORP in the environment.
var NanoRP = sync.OnceValue(func() bool {
	return os.Getenv("COURIER_TEST_NANORP") != ""
})

// StoreOn returns whether the nanoRP suite keeps the DynamoDB store on: the mode of a deployment that runs a
// DynamoDB-compatible server beside its own PostgreSQL, with S3 still off. It's selected by setting
// COURIER_TEST_STORE in the environment beside COURIER_TEST_NANORP. The server's test image accepts only key
// ids of AWS's form, so the suite signs with the documentation's example credential in this mode.
var StoreOn = sync.OnceValue(func() bool {
	return NanoRP() && os.Getenv("COURIER_TEST_STORE") != ""
})

// Runtime returns a runtime for the test environment with the runtime and models layer started - what most
// tests want.
func Runtime(t *testing.T) (context.Context, *runtime.Runtime) {
	rt := NewRuntime(t)

	// start the runtime's writers and the models layer's caches, spools and batched writers
	require.NoError(t, rt.Start())
	require.NoError(t, models.Start(rt))

	t.Cleanup(func() {
		models.Stop()
		rt.Stop()
	})

	return t.Context(), rt
}

// NewRuntime returns a runtime for the test environment without starting the models layer - for tests of things
// like the server which own that lifecycle themselves.
func NewRuntime(t *testing.T) *runtime.Runtime {
	cfg := runtime.NewDefaultConfig()
	cfg.DB = "postgres://courier_test:temba@postgres:5432/courier_test?sslmode=disable"
	cfg.Valkey = assertvk.ClaimDB(t).URL // this test's own database - see valkey.go
	cfg.MediaDomain = "nyaruka.s3.com"

	// AWS credentials and region are resolved from the standard SDK default chain, so export them as
	// the standard env vars (dev values) rather than via courier config
	t.Setenv("AWS_ACCESS_KEY_ID", "root")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "tembatemba")
	t.Setenv("AWS_REGION", "us-east-1")
	if StoreOn() {
		t.Setenv("AWS_ACCESS_KEY_ID", "AKIAIOSFODNN7EXAMPLE")
		t.Setenv("AWS_SECRET_ACCESS_KEY", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY")
	}

	// configure S3 to use the dev stack's S3 (SeaweedFS)
	cfg.S3Endpoint = "http://s3:8333"
	cfg.S3AttachmentsBucket = "test-attachments"
	cfg.S3PublicBucket = "test-default"
	cfg.S3PathStyle = true
	cfg.DynamoEndpoint = "http://dynamodb:8000"
	cfg.DynamoTablePrefix = "Test"
	cfg.SpoolDir = absPath("./_test_spool")

	if NanoRP() {
		cfg.S3AttachmentsBucket = ""
		cfg.AttachmentsDir = t.TempDir()
		if !StoreOn() {
			cfg.DynamoTablePrefix = ""
		}
	}

	// items spooled by a previous test run would be replayed into this run's reset database
	require.NoError(t, os.RemoveAll(cfg.SpoolDir))

	// tests get the same SSRF blocklist as production, which NewRuntime reads from the parsed config
	require.NoError(t, cfg.Parse())

	rt, err := runtime.NewRuntime(cfg)
	require.NoError(t, err)

	// create Postgres tables if necessary
	_, err = rt.DB.Exec("SELECT * from orgs_org")
	if err != nil {
		ResetDB(t, rt)
	}

	// create Dynamo tables if necessary
	if rt.Dynamo.Enabled() {
		dyntest.CreateTables(t, rt.Dynamo.Main.Client(), testdataPath("dynamo.json"), false)
	}

	rt.Centrifugo = centrifugo.NewService(centrifugo.NewMockClient(), rt.VK)

	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo})))

	t.Cleanup(func() {
		rt.DB.Close()
		rt.VK.Close()
	})

	return rt
}

func ResetDB(t *testing.T, rt *runtime.Runtime) {
	rt.DB.MustExec(string(ReadFile(t, testdataPath("schema.sql"))))
	rt.DB.MustExec(string(ReadFile(t, testdataPath("data.sql"))))
}

func ResetValkey(t *testing.T, rt *runtime.Runtime) {
	r := rt.VK.Get()
	defer r.Close()

	_, err := r.Do("FLUSHDB")
	require.NoError(t, err)
}

// CentrifugoHistory returns the JSON payloads published to the given Centrifugo channel, oldest first. The runtime's
// Centrifugo client is a mock so this reads back what the test published rather than hitting a real server.
func CentrifugoHistory(t *testing.T, rt *runtime.Runtime, channel string) []json.RawMessage {
	t.Helper()

	var history []json.RawMessage
	for _, p := range rt.Centrifugo.Client.(*centrifugo.MockClient).Publications() {
		if p.Channel == channel {
			// Publication.Data is any but the mock records publications with their data re-marshaled
			history = append(history, p.Data.(json.RawMessage))
		}
	}
	return history
}

// Converts a project root relative path to an absolute path usable in any test. This is needed because go tests
// are run with a working directory set to the current module being tested.
func absPath(p string) string {
	// start in working directory and go up until we are in a directory containing go.mod
	dir, _ := os.Getwd()
	for dir != "/" {
		if _, err := os.Stat(path.Join(dir, "go.mod")); err == nil {
			break
		}
		dir = path.Dir(dir)
	}
	return path.Join(dir, p)
}

func ReadFile(t *testing.T, path string) []byte {
	t.Helper()

	d, err := os.ReadFile(path)
	require.NoError(t, err)
	return d
}

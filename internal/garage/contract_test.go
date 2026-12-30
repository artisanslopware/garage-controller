//go:build garage_contract

package garage

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

const contractAdminToken = "garage-controller-contract-test-token"

type localGarageServer struct {
	httpClient *HTTPClient
	execClient *ExecLayoutClient
}

type osExecRunner struct {
	env []string
}

func (r osExecRunner) Run(ctx context.Context, args []string, input io.Reader) (ExecResult, error) {
	if len(args) == 0 {
		return ExecResult{}, errors.New("command is required")
	}
	cmd := exec.CommandContext(ctx, args[0], args[1:]...)
	cmd.Env = append(os.Environ(), r.env...)
	cmd.Stdin = input
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	exitCode := 0
	if err != nil {
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) {
			return ExecResult{}, err
		}
		exitCode = exitErr.ExitCode()
	}
	return ExecResult{Stdout: stdout.Bytes(), Stderr: stderr.Bytes(), ExitCode: exitCode}, nil
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func startLocalGarageServer(t *testing.T) *localGarageServer {
	t.Helper()

	if binary := resolveGarageBinary(); binary != "" {
		return startNativeGarageServer(t, binary)
	}
	if docker, err := exec.LookPath("docker"); err == nil {
		return startDockerGarageServer(t, docker)
	}
	t.Fatal("real Garage contract tests require a local `garage` binary (set GARAGE_BINARY or use nix develop on Linux) or `docker`")
	return nil
}

func resolveGarageBinary() string {
	if configured := strings.TrimSpace(os.Getenv("GARAGE_BINARY")); configured != "" {
		return configured
	}
	path, err := exec.LookPath("garage")
	if err != nil {
		return ""
	}
	return path
}

func startNativeGarageServer(t *testing.T, binary string) *localGarageServer {
	t.Helper()

	dir := t.TempDir()
	metaDir := filepath.Join(dir, "meta")
	dataDir := filepath.Join(dir, "data")
	if err := os.MkdirAll(metaDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		t.Fatal(err)
	}

	rpcPort := reserveLocalPort(t)
	s3Port := reserveLocalPort(t)
	adminPort := reserveLocalPort(t)
	configPath := filepath.Join(dir, "garage.toml")
	config := fmt.Sprintf(`metadata_dir = %q
data_dir = %q
db_engine = "lmdb"
replication_factor = 1
rpc_bind_addr = "127.0.0.1:%d"
rpc_public_addr = "127.0.0.1:%d"
rpc_secret = %q

[s3_api]
api_bind_addr = "127.0.0.1:%d"
s3_region = "garage"

[admin]
api_bind_addr = "127.0.0.1:%d"
`, metaDir, dataDir, rpcPort, rpcPort, randomHex(t, 32), s3Port, adminPort)
	if err := os.WriteFile(configPath, []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}

	logs := &lockedBuffer{}
	cmd := exec.Command(binary, "--config", configPath, "server")
	cmd.Env = append(os.Environ(), "GARAGE_ADMIN_TOKEN="+contractAdminToken)
	cmd.Stdout = logs
	cmd.Stderr = logs
	if err := cmd.Start(); err != nil {
		t.Fatalf("start native garage server: %v", err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		waitBounded(cmd, 5*time.Second)
		if t.Failed() {
			t.Logf("garage server logs:\n%s", logs.String())
		}
	})

	endpoint := fmt.Sprintf("http://127.0.0.1:%d", adminPort)
	httpClient, err := NewHTTPClient(endpoint, contractAdminToken, nil)
	if err != nil {
		t.Fatal(err)
	}
	waitForGarageReady(t, httpClient, logs)
	execClient := NewExecLayoutClient(
		osExecRunner{env: []string{"GARAGE_ADMIN_TOKEN=" + contractAdminToken}},
		binary, "--config", configPath,
	)
	return &localGarageServer{httpClient: httpClient, execClient: execClient}
}

var (
	dockerPullOnce sync.Once
	dockerPullErr  error
)

func ensureDockerImage(t *testing.T, docker, image string) {
	t.Helper()
	dockerPullOnce.Do(func() {
		inspectCtx, inspectCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer inspectCancel()
		if exec.CommandContext(inspectCtx, docker, "image", "inspect", image).Run() == nil {
			return
		}
		pullCtx, pullCancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer pullCancel()
		out, err := exec.CommandContext(pullCtx, docker, "pull", image).CombinedOutput()
		if err != nil {
			dockerPullErr = fmt.Errorf("pull %s: %w: %s", image, err, strings.TrimSpace(string(out)))
		}
	})
	if dockerPullErr != nil {
		t.Fatal(dockerPullErr)
	}
}

func startDockerGarageServer(t *testing.T, docker string) *localGarageServer {
	t.Helper()

	version := strings.TrimSpace(os.Getenv("GARAGE_VERSION"))
	if version == "" {
		version = "2.6.0"
	}
	image := "dxflrs/garage:v" + version
	ensureDockerImage(t, docker, image)

	adminPort := reserveLocalPort(t)
	containerName := "garage-contract-" + randomHex(t, 6)

	dir := t.TempDir()
	configPath := filepath.Join(dir, "garage.toml")
	config := fmt.Sprintf(`metadata_dir = "/tmp/garage-meta"
data_dir = "/tmp/garage-data"
db_engine = "lmdb"
replication_factor = 1
rpc_bind_addr = "127.0.0.1:3901"
rpc_public_addr = "127.0.0.1:3901"
rpc_secret = %q

[s3_api]
api_bind_addr = "127.0.0.1:3900"
s3_region = "garage"

[admin]
api_bind_addr = "0.0.0.0:3903"
`, randomHex(t, 32))
	if err := os.WriteFile(configPath, []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}

	logs := &lockedBuffer{}
	cmd := exec.Command(
		docker, "run", "--rm",
		"--pull=never",
		"--name", containerName,
		"-p", fmt.Sprintf("127.0.0.1:%d:3903", adminPort),
		"-e", "GARAGE_ADMIN_TOKEN="+contractAdminToken,
		"-e", "GARAGE_CONFIG_FILE=/etc/garage.toml",
		"-v", configPath+":/etc/garage.toml:ro",
		image, "/garage", "server",
	)
	cmd.Stdout = logs
	cmd.Stderr = logs
	if err := cmd.Start(); err != nil {
		t.Fatalf("start docker garage server: %v", err)
	}
	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer stopCancel()
		_ = exec.CommandContext(stopCtx, docker, "rm", "-f", containerName).Run()
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		waitBounded(cmd, 5*time.Second)
		if t.Failed() {
			t.Logf("garage container logs:\n%s", logs.String())
		}
	})

	endpoint := fmt.Sprintf("http://127.0.0.1:%d", adminPort)
	httpClient, err := NewHTTPClient(endpoint, contractAdminToken, nil)
	if err != nil {
		t.Fatal(err)
	}
	waitForGarageReady(t, httpClient, logs)
	execClient := NewExecLayoutClient(
		osExecRunner{},
		docker, "exec", "-i", containerName, "/garage", "--config", "/etc/garage.toml",
	)
	return &localGarageServer{httpClient: httpClient, execClient: execClient}
}

func waitBounded(cmd *exec.Cmd, timeout time.Duration) {
	done := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(timeout):
	}
}

func reserveLocalPort(t *testing.T) int {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = listener.Close()
	}()
	return listener.Addr().(*net.TCPAddr).Port
}

func waitForGarageReady(t *testing.T, client *HTTPClient, logs *lockedBuffer) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		_, err := client.GetClusterStatus(ctx)
		cancel()
		if err == nil {
			return
		}
		lastErr = err
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for Garage GetClusterStatus (last error: %v)\nlogs:\n%s", lastErr, logs.String())
}

func randomHex(t *testing.T, byteLen int) string {
	t.Helper()
	buf := make([]byte, byteLen)
	if _, err := rand.Read(buf); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(buf)
}

func initializeSingleNode(t *testing.T, srv *localGarageServer) string {
	t.Helper()
	ctx := context.Background()
	status, err := srv.httpClient.GetClusterStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(status.Nodes) != 1 || !status.Nodes[0].IsUp {
		t.Fatalf("unexpected cluster status: %#v", status)
	}
	node := status.Nodes[0]
	change := LayoutRoleChange{
		ID:       node.ID,
		Zone:     "dc1",
		Tags:     []string{"primary"},
		Capacity: uint64Ptr(1 << 30),
	}
	if _, err := srv.httpClient.UpdateClusterLayout(ctx, LayoutUpdateRequest{Roles: []LayoutRoleChange{change}}); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.httpClient.ApplyClusterLayout(ctx, 1); err != nil {
		t.Fatal(err)
	}
	return node.ID
}

func TestContractLayoutStagingCompensationAndApply(t *testing.T) {
	srv := startLocalGarageServer(t)
	ctx := context.Background()

	// Verify both HTTP and CLI JSON API return complete version-0 observations.
	httpStatus, err := srv.httpClient.GetClusterStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	execStatus, err := srv.execClient.GetClusterStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(httpStatus.Nodes) != 1 || !httpStatus.Nodes[0].IsUp {
		t.Fatalf("unexpected HTTP cluster status: %#v", httpStatus)
	}
	node := httpStatus.Nodes[0]
	if httpStatus.LayoutVersion != 0 || execStatus.LayoutVersion != 0 || len(execStatus.Nodes) != 1 || execStatus.Nodes[0].ID != node.ID {
		t.Fatalf("status mismatch: http=%#v exec=%#v", httpStatus, execStatus)
	}

	httpLayout, err := srv.httpClient.GetClusterLayout(ctx)
	if err != nil {
		t.Fatal(err)
	}
	execLayout, err := srv.execClient.GetClusterLayout(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if httpLayout.Version != 0 || execLayout.Version != 0 || len(httpLayout.Roles) != 0 || httpLayout.HasStaging() || execLayout.HasStaging() {
		t.Fatalf("unexpected initial layout: http=%#v exec=%#v", httpLayout, execLayout)
	}

	// Stage initial assignment, preview it, and verify RemovalChange neutralizes uncommitted staging.
	initialChange := LayoutRoleChange{
		ID:       node.ID,
		Zone:     "dc1",
		Tags:     []string{"a", "b"},
		Capacity: uint64Ptr(1 << 30),
	}

	staged, err := srv.execClient.UpdateClusterLayout(ctx, LayoutUpdateRequest{Roles: []LayoutRoleChange{initialChange}})
	if err != nil {
		t.Fatal(err)
	}
	if !staged.HasStaging() || !staged.StagedExactly(initialChange) {
		t.Fatalf("staged layout = %#v, want exact match for %#v", staged, initialChange)
	}
	preview, err := srv.execClient.PreviewClusterLayoutChanges(ctx)
	if err != nil || preview.Error != "" || preview.NewLayout == nil {
		t.Fatalf("preview = %#v, err = %v", preview, err)
	}

	restoreInitial, err := staged.RestoreStaging(0, initialChange)
	if err != nil || !restoreInitial.Remove {
		t.Fatalf("RestoreStaging(0) = %#v, %v, want RemovalChange", restoreInitial, err)
	}
	neutralized, err := srv.execClient.UpdateClusterLayout(ctx, LayoutUpdateRequest{Roles: []LayoutRoleChange{restoreInitial}})
	if err != nil {
		t.Fatal(err)
	}
	if neutralized.HasStaging() || neutralized.Version != 0 {
		t.Fatalf("after initial compensation: %#v, want empty staging at v0", neutralized)
	}

	// Re-stage and commit version 1.
	if _, err := srv.execClient.UpdateClusterLayout(ctx, LayoutUpdateRequest{Roles: []LayoutRoleChange{initialChange}}); err != nil {
		t.Fatal(err)
	}
	applied, err := srv.execClient.ApplyClusterLayout(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	if applied.Layout.Version != 1 || !applied.Layout.Applied(initialChange) || applied.Layout.HasStaging() {
		t.Fatalf("applied v1 = %#v", applied.Layout)
	}

	// Stage a v1 -> v2 update, compensate back to the v1 role, then re-stage and apply v2.
	updatedChange := LayoutRoleChange{
		ID:       node.ID,
		Zone:     "dc1",
		Tags:     []string{"fast"},
		Capacity: uint64Ptr(2 << 30),
	}

	stagedV1, err := srv.httpClient.UpdateClusterLayout(ctx, LayoutUpdateRequest{Roles: []LayoutRoleChange{updatedChange}})
	if err != nil {
		t.Fatal(err)
	}
	if !stagedV1.StagedExactly(updatedChange) {
		t.Fatalf("staged v1 update = %#v", stagedV1)
	}
	restoreV1, err := stagedV1.RestoreStaging(1, updatedChange)
	if err != nil || restoreV1.Remove {
		t.Fatalf("RestoreStaging(1) = %#v, %v, want previous role assignment", restoreV1, err)
	}
	neutralizedV1, err := srv.httpClient.UpdateClusterLayout(ctx, LayoutUpdateRequest{Roles: []LayoutRoleChange{restoreV1}})
	if err != nil {
		t.Fatal(err)
	}
	if neutralizedV1.HasStaging() || neutralizedV1.Version != 1 {
		t.Fatalf("after v1 compensation: %#v", neutralizedV1)
	}

	if _, err := srv.httpClient.UpdateClusterLayout(ctx, LayoutUpdateRequest{Roles: []LayoutRoleChange{updatedChange}}); err != nil {
		t.Fatal(err)
	}
	appliedV2, err := srv.httpClient.ApplyClusterLayout(ctx, 2)
	if err != nil {
		t.Fatal(err)
	}
	if appliedV2.Layout.Version != 2 || !appliedV2.Layout.Applied(updatedChange) {
		t.Fatalf("applied v2 = %#v", appliedV2.Layout)
	}

	// Applying a stale version must return a structured definitive APIError (Garage v2 returns 500 InternalError).
	_, err = srv.httpClient.ApplyClusterLayout(ctx, 1)
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.Code == "" || !apiErr.Definitive {
		t.Fatalf("stale apply error = %#v, want structured definitive APIError", err)
	}

	// Admin token lifecycle over CLI JSON API.
	createdToken, err := srv.execClient.CreateAdminToken(ctx, "contract-owner", []string{"GetClusterStatus", "ListBuckets", "UpdateBucket", "AddBucketAlias", "RemoveBucketAlias", "UpdateKey"})
	if err != nil {
		t.Fatal(err)
	}
	if createdToken.SecretToken == "" || createdToken.ID == nil || *createdToken.ID == "" {
		t.Fatalf("created token = %#v", createdToken)
	}
	info, err := srv.execClient.GetAdminTokenInfo(ctx, *createdToken.ID)
	if err != nil || info.Name != "contract-owner" || info.Expired {
		t.Fatalf("token info = %#v, %v", info, err)
	}
	listedTokens, err := srv.execClient.ListAdminTokens(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(listedTokens, func(token AdminTokenInfo) bool {
		return token.ID != nil && *token.ID == *createdToken.ID && token.Name == "contract-owner"
	}) {
		t.Fatalf("ListAdminTokens() = %#v, want created token %q", listedTokens, *createdToken.ID)
	}
	if err := srv.execClient.RevokeAdminToken(ctx, *createdToken.ID, "contract-owner"); err != nil {
		t.Fatal(err)
	}
	if err := srv.execClient.RevokeAdminToken(ctx, *createdToken.ID, "contract-owner"); err != nil {
		t.Fatalf("idempotent revoke error = %v", err)
	}
}

func TestContractBucketIdentityUniquenessAndAbsence(t *testing.T) {
	srv := startLocalGarageServer(t)
	initializeSingleNode(t, srv)
	ctx := context.Background()

	// Absence by alias and ID must classify as 404 NoSuchBucket.
	for _, ref := range []BucketReference{{GlobalAlias: "missing-bucket"}, {ID: strings.Repeat("0", 64)}} {
		_, err := srv.httpClient.GetBucketInfo(ctx, ref)
		var apiErr *APIError
		if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusNotFound || apiErr.Code != "NoSuchBucket" {
			t.Fatalf("GetBucketInfo(%#v) error = %#v, want 404 NoSuchBucket", ref, err)
		}
	}

	created, err := srv.httpClient.CreateBucket(ctx, "contract-bucket")
	if err != nil {
		t.Fatal(err)
	}
	if created.ID == "" || !slices.Contains(created.GlobalAliases, "contract-bucket") {
		t.Fatalf("created bucket = %#v", created)
	}

	// Duplicate globalAlias creation must classify as 409 BucketAlreadyExists.
	_, dupErr := srv.httpClient.CreateBucket(ctx, "contract-bucket")
	var dupAPI *APIError
	if !errors.As(dupErr, &dupAPI) || dupAPI.StatusCode != http.StatusConflict || dupAPI.Code != "BucketAlreadyExists" {
		t.Fatalf("duplicate CreateBucket error = %#v, want 409 BucketAlreadyExists", dupErr)
	}

	byID, err := srv.httpClient.GetBucketInfo(ctx, BucketReference{ID: created.ID})
	if err != nil || byID.ID != created.ID {
		t.Fatalf("GetBucketInfo(ID) = %#v, %v", byID, err)
	}
	if byID.Bytes == nil || *byID.Bytes != 0 ||
		byID.Objects == nil || *byID.Objects != 0 ||
		byID.UnfinishedMultipartUploadBytes == nil || *byID.UnfinishedMultipartUploadBytes != 0 {
		t.Fatalf("GetBucketInfo(ID) usage = bytes:%v objects:%v unfinishedMPUBytes:%v, want non-nil zeros", byID.Bytes, byID.Objects, byID.UnfinishedMultipartUploadBytes)
	}
	byAlias, err := srv.httpClient.GetBucketInfo(ctx, BucketReference{GlobalAlias: "contract-bucket"})
	if err != nil || byAlias.ID != created.ID {
		t.Fatalf("GetBucketInfo(alias) = %#v, %v", byAlias, err)
	}

	// Reservation alias lifecycle: create with reservation alias, attach target alias, verify uniqueness, then remove reservation alias.
	reservationAlias := "gc-uid-" + randomHex(t, 20)
	reserved, err := srv.httpClient.CreateBucket(ctx, reservationAlias)
	if err != nil {
		t.Fatal(err)
	}
	if reserved.ID == "" || !slices.Equal(reserved.GlobalAliases, []string{reservationAlias}) || len(reserved.LocalAliases) != 0 {
		t.Fatalf("reserved bucket = %#v", reserved)
	}

	// Adding an alias already owned by another bucket must fail with 400 InvalidRequest.
	_, aliasConflictErr := srv.httpClient.AddBucketAlias(ctx, reserved.ID, "contract-bucket")
	var aliasConflictAPI *APIError
	if !errors.Is(aliasConflictErr, ErrBucketAlreadyExists) || !errors.As(aliasConflictErr, &aliasConflictAPI) || aliasConflictAPI.StatusCode != http.StatusBadRequest || aliasConflictAPI.Code != "InvalidRequest" {
		t.Fatalf("conflicting AddBucketAlias error = %#v, want ErrBucketAlreadyExists (400 InvalidRequest)", aliasConflictErr)
	}

	// Adding an invalid alias must fail with 400 InvalidBucketName.
	_, invalidAliasErr := srv.httpClient.AddBucketAlias(ctx, reserved.ID, "BAD_NAME")
	var invalidAliasAPI *APIError
	if !errors.As(invalidAliasErr, &invalidAliasAPI) || invalidAliasAPI.StatusCode != http.StatusBadRequest || invalidAliasAPI.Code != "InvalidBucketName" {
		t.Fatalf("invalid AddBucketAlias error = %#v, want 400 InvalidBucketName", invalidAliasErr)
	}

	// Removing the sole alias must fail so unaliased buckets cannot be left behind via unaliasing.
	_, soleRemoveErr := srv.httpClient.RemoveBucketAlias(ctx, reserved.ID, reservationAlias)
	var soleRemoveAPI *APIError
	if !errors.As(soleRemoveErr, &soleRemoveAPI) || soleRemoveAPI.StatusCode != http.StatusBadRequest || soleRemoveAPI.Code != "InvalidRequest" {
		t.Fatalf("sole RemoveBucketAlias error = %#v, want 400 InvalidRequest", soleRemoveErr)
	}

	// Attaching target global alias must succeed and be idempotent on the same bucket.
	withTarget, err := srv.httpClient.AddBucketAlias(ctx, reserved.ID, "target-bucket")
	if err != nil || !slices.Contains(withTarget.GlobalAliases, reservationAlias) || !slices.Contains(withTarget.GlobalAliases, "target-bucket") {
		t.Fatalf("AddBucketAlias(target-bucket) = %#v, %v", withTarget, err)
	}
	withTargetAgain, err := srv.httpClient.AddBucketAlias(ctx, reserved.ID, "target-bucket")
	if err != nil || !slices.Contains(withTargetAgain.GlobalAliases, "target-bucket") {
		t.Fatalf("idempotent AddBucketAlias(target-bucket) = %#v, %v", withTargetAgain, err)
	}

	// Removing the reservation alias leaves only the target alias and frees the reservation alias.
	afterRemove, err := srv.httpClient.RemoveBucketAlias(ctx, reserved.ID, reservationAlias)
	if err != nil || !slices.Equal(afterRemove.GlobalAliases, []string{"target-bucket"}) {
		t.Fatalf("RemoveBucketAlias(reservation) = %#v, %v", afterRemove, err)
	}
	_, err = srv.httpClient.GetBucketInfo(ctx, BucketReference{GlobalAlias: reservationAlias})
	var removedAliasAPI *APIError
	if !errors.As(err, &removedAliasAPI) || removedAliasAPI.StatusCode != http.StatusNotFound || removedAliasAPI.Code != "NoSuchBucket" {
		t.Fatalf("GetBucketInfo(removed reservation) = %#v, want 404 NoSuchBucket", err)
	}

	// A late create after alias removal can reuse the freed alias on a distinct bucket ID.
	late, err := srv.httpClient.CreateBucket(ctx, reservationAlias)
	if err != nil || late.ID == "" || late.ID == reserved.ID {
		t.Fatalf("late CreateBucket(reservation) = %#v, %v", late, err)
	}
	if err := srv.httpClient.DeleteBucket(ctx, late.ID); err != nil {
		t.Fatal(err)
	}
	if err := srv.httpClient.DeleteBucket(ctx, reserved.ID); err != nil {
		t.Fatal(err)
	}

	if err := srv.httpClient.DeleteBucket(ctx, created.ID); err != nil {
		t.Fatal(err)
	}
	// Retrying DeleteBucket on a deleted bucket must return 404 NoSuchBucket.
	repeatDeleteErr := srv.httpClient.DeleteBucket(ctx, created.ID)
	var repeatDeleteAPI *APIError
	if !errors.As(repeatDeleteErr, &repeatDeleteAPI) || repeatDeleteAPI.StatusCode != http.StatusNotFound || repeatDeleteAPI.Code != "NoSuchBucket" {
		t.Fatalf("repeat DeleteBucket error = %#v, want 404 NoSuchBucket", repeatDeleteErr)
	}
	_, err = srv.httpClient.GetBucketInfo(ctx, BucketReference{ID: created.ID})
	var afterDelete *APIError
	if !errors.As(err, &afterDelete) || afterDelete.StatusCode != http.StatusNotFound || afterDelete.Code != "NoSuchBucket" {
		t.Fatalf("GetBucketInfo after delete = %#v, want 404 NoSuchBucket", err)
	}
}

func TestContractAccessKeyImportVerifyAndDelete(t *testing.T) {
	srv := startLocalGarageServer(t)
	initializeSingleNode(t, srv)
	ctx := context.Background()

	keyID := "GK" + randomHex(t, 12)
	secret := randomHex(t, 32)
	otherSecret := randomHex(t, 32)

	if _, _, err := srv.httpClient.GetKeyInfo(ctx, keyID, ""); !errors.Is(err, ErrNoSuchAccessKey) {
		t.Fatalf("GetKeyInfo(absent) error = %v, want ErrNoSuchAccessKey", err)
	}

	imported, err := srv.httpClient.ImportKey(ctx, keyID, secret, "default/contract-key")
	if err != nil {
		t.Fatal(err)
	}
	if imported.ID != keyID || imported.Name != "default/contract-key" {
		t.Fatalf("ImportKey() = %#v", imported)
	}

	got, matches, err := srv.httpClient.GetKeyInfo(ctx, keyID, SecretDigest(secret))
	if err != nil || got.ID != keyID || !matches {
		t.Fatalf("GetKeyInfo(exact) = %#v, matches=%v, err=%v", got, matches, err)
	}
	if _, matches, err := srv.httpClient.GetKeyInfo(ctx, keyID, SecretDigest(otherSecret)); err != nil || matches {
		t.Fatalf("GetKeyInfo(mismatch) matches=%v, err=%v", matches, err)
	}

	// Importing the same key ID with identical or different credentials must return ErrKeyAlreadyExists
	// and never overwrite the original secret.
	if _, err := srv.httpClient.ImportKey(ctx, keyID, secret, "default/contract-key"); !errors.Is(err, ErrKeyAlreadyExists) {
		t.Fatalf("duplicate ImportKey error = %v, want ErrKeyAlreadyExists", err)
	}
	if _, err := srv.httpClient.ImportKey(ctx, keyID, otherSecret, "default/collision"); !errors.Is(err, ErrKeyAlreadyExists) {
		t.Fatalf("conflicting ImportKey error = %v, want ErrKeyAlreadyExists", err)
	}
	if _, matches, err := srv.httpClient.GetKeyInfo(ctx, keyID, SecretDigest(secret)); err != nil || !matches {
		t.Fatalf("original credential after collision: matches=%v, err=%v", matches, err)
	}

	if err := srv.httpClient.DeleteKey(ctx, keyID); err != nil {
		t.Fatal(err)
	}
	if err := srv.httpClient.DeleteKey(ctx, keyID); err != nil {
		t.Fatalf("idempotent DeleteKey error = %v", err)
	}
	if _, _, err := srv.httpClient.GetKeyInfo(ctx, keyID, ""); !errors.Is(err, ErrNoSuchAccessKey) {
		t.Fatalf("GetKeyInfo after delete error = %v, want ErrNoSuchAccessKey", err)
	}
	// Garage reserves deleted key IDs with tombstones, rejecting reimport with ErrKeyAlreadyExists.
	if _, err := srv.httpClient.ImportKey(ctx, keyID, secret, "default/reimport"); !errors.Is(err, ErrKeyAlreadyExists) {
		t.Fatalf("reimport after delete error = %v, want ErrKeyAlreadyExists", err)
	}
}

func TestContractBucketPermissionGrantsAndAbsence(t *testing.T) {
	srv := startLocalGarageServer(t)
	initializeSingleNode(t, srv)
	ctx := context.Background()

	absentBucketID := strings.Repeat("f", 64)
	absentKeyID := "GK" + randomHex(t, 12)
	keyID := "GK" + randomHex(t, 12)
	secret := randomHex(t, 32)
	if _, err := srv.httpClient.ImportKey(ctx, keyID, secret, "default/perm-key"); err != nil {
		t.Fatal(err)
	}

	if _, err := srv.httpClient.GetBucketKeyPermissions(ctx, absentBucketID, keyID); !errors.Is(err, ErrNoSuchBucket) {
		t.Fatalf("GetBucketKeyPermissions(absent) error = %v, want ErrNoSuchBucket", err)
	}
	if err := srv.httpClient.AllowBucketKey(ctx, absentBucketID, keyID, BucketPermissions{Read: true}); !errors.Is(err, ErrNoSuchBucket) {
		t.Fatalf("AllowBucketKey(absent bucket) error = %v, want ErrNoSuchBucket", err)
	}
	if err := srv.httpClient.DenyBucketKey(ctx, absentBucketID, keyID, BucketPermissions{Read: true}); !errors.Is(err, ErrNoSuchBucket) {
		t.Fatalf("DenyBucketKey(absent bucket) error = %v, want ErrNoSuchBucket", err)
	}

	bucket, err := srv.httpClient.CreateBucket(ctx, "perm-bucket")
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.httpClient.AllowBucketKey(ctx, bucket.ID, absentKeyID, BucketPermissions{Read: true}); !errors.Is(err, ErrNoSuchAccessKey) {
		t.Fatalf("AllowBucketKey(absent key) error = %v, want ErrNoSuchAccessKey", err)
	}
	if err := srv.httpClient.DenyBucketKey(ctx, bucket.ID, absentKeyID, BucketPermissions{Read: true}); !errors.Is(err, ErrNoSuchAccessKey) {
		t.Fatalf("DenyBucketKey(absent key) error = %v, want ErrNoSuchAccessKey", err)
	}

	perms, err := srv.httpClient.GetBucketKeyPermissions(ctx, bucket.ID, keyID)
	if err != nil || perms != (BucketPermissions{}) {
		t.Fatalf("initial permissions = %#v, %v", perms, err)
	}

	// Granting Read/Write must add to an existing Owner grant without clearing it.
	if err := srv.httpClient.AllowBucketKey(ctx, bucket.ID, keyID, BucketPermissions{Owner: true}); err != nil {
		t.Fatal(err)
	}
	if err := srv.httpClient.AllowBucketKey(ctx, bucket.ID, keyID, BucketPermissions{Read: true, Write: true}); err != nil {
		t.Fatal(err)
	}
	if err := srv.httpClient.AllowBucketKey(ctx, bucket.ID, keyID, BucketPermissions{Read: true, Write: true}); err != nil {
		t.Fatalf("idempotent AllowBucketKey error = %v", err)
	}
	wantAll := BucketPermissions{Read: true, Write: true, Owner: true}
	perms, err = srv.httpClient.GetBucketKeyPermissions(ctx, bucket.ID, keyID)
	if err != nil || perms != wantAll {
		t.Fatalf("permissions after additive allow = %#v, %v, want %#v", perms, err, wantAll)
	}

	if err := srv.httpClient.DenyBucketKey(ctx, bucket.ID, keyID, BucketPermissions{Write: true}); err != nil {
		t.Fatal(err)
	}
	if err := srv.httpClient.DenyBucketKey(ctx, bucket.ID, keyID, BucketPermissions{Write: true}); err != nil {
		t.Fatalf("idempotent DenyBucketKey error = %v", err)
	}
	perms, err = srv.httpClient.GetBucketKeyPermissions(ctx, bucket.ID, keyID)
	if err != nil || perms != (BucketPermissions{Read: true, Owner: true}) {
		t.Fatalf("permissions after deny = %#v, %v, want Read+Owner", perms, err)
	}
}

func TestContractDeleteKeyWithActiveBucketGrants(t *testing.T) {
	srv := startLocalGarageServer(t)
	initializeSingleNode(t, srv)
	ctx := context.Background()

	liveBucket, err := srv.httpClient.CreateBucket(ctx, "delete-key-live-bucket")
	if err != nil {
		t.Fatal(err)
	}
	removedBucket, err := srv.httpClient.CreateBucket(ctx, "delete-key-removed-bucket")
	if err != nil {
		t.Fatal(err)
	}

	keyID := "GK" + randomHex(t, 12)
	secret := randomHex(t, 32)
	if _, err := srv.httpClient.ImportKey(ctx, keyID, secret, "default/granted-key"); err != nil {
		t.Fatal(err)
	}
	if err := srv.httpClient.AllowBucketKey(ctx, liveBucket.ID, keyID, BucketPermissions{Read: true, Write: true, Owner: true}); err != nil {
		t.Fatal(err)
	}
	if err := srv.httpClient.AllowBucketKey(ctx, removedBucket.ID, keyID, BucketPermissions{Read: true}); err != nil {
		t.Fatal(err)
	}
	// Attach a local alias directly through the Admin API to exercise both cleanup loops inside Garage's DeleteKey.
	localAliasReq := struct {
		BucketID    string `json:"bucketId"`
		AccessKeyID string `json:"accessKeyId"`
		LocalAlias  string `json:"localAlias"`
	}{BucketID: liveBucket.ID, AccessKeyID: keyID, LocalAlias: "local-alias"}
	if err := srv.httpClient.doJSON(ctx, http.MethodPost, "/v2/AddBucketAlias", nil, localAliasReq, nil); err != nil {
		t.Fatal(err)
	}
	if err := srv.httpClient.DeleteBucket(ctx, removedBucket.ID); err != nil {
		t.Fatal(err)
	}

	// DeleteKey must complete promptly without pre-revoking bucket grants or local aliases.
	deleteCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := srv.httpClient.DeleteKey(deleteCtx, keyID); err != nil {
		t.Fatalf("DeleteKey() with active grants error = %v", err)
	}

	if _, _, err := srv.httpClient.GetKeyInfo(ctx, keyID, ""); !errors.Is(err, ErrNoSuchAccessKey) {
		t.Fatalf("GetKeyInfo() after DeleteKey error = %v, want ErrNoSuchAccessKey", err)
	}
	perms, err := srv.httpClient.GetBucketKeyPermissions(ctx, liveBucket.ID, keyID)
	if err != nil || perms != (BucketPermissions{}) {
		t.Fatalf("bucket permissions after DeleteKey = %#v, %v, want empty", perms, err)
	}
	info, err := srv.httpClient.GetBucketInfo(ctx, BucketReference{ID: liveBucket.ID})
	if err != nil || len(info.LocalAliases) != 0 {
		t.Fatalf("bucket local aliases after DeleteKey = %#v, %v, want empty", info.LocalAliases, err)
	}
}

func TestContractBucketQuotasLocalAliasesAndKeyUpdates(t *testing.T) {
	srv := startLocalGarageServer(t)
	initializeSingleNode(t, srv)
	ctx := context.Background()

	b1, err := srv.httpClient.CreateBucket(ctx, "cfg-bucket-one")
	if err != nil {
		t.Fatal(err)
	}
	b2, err := srv.httpClient.CreateBucket(ctx, "cfg-bucket-two")
	if err != nil {
		t.Fatal(err)
	}
	maxSize := uint64(1048576)
	maxObjects := uint64(42)
	indexDoc := "index.html"
	errorDoc := "404.html"
	code404 := int32(404)
	prefix := "docs/"
	replacePrefix := "guide/"
	routingRules := []BucketWebsiteRoutingRule{
		{
			Condition: &BucketWebsiteCondition{HTTPErrorCodeReturnedEquals: &code404, KeyPrefixEquals: &prefix},
			Redirect:  BucketWebsiteRedirect{HostName: "example.com", Protocol: "https", ReplaceKeyPrefixWith: &replacePrefix},
		},
		{
			// Garage accepts protocol without hostName only when HttpRedirectCode is omitted.
			Redirect: BucketWebsiteRedirect{Protocol: "https"},
		},
	}
	maxAge := int64(3600)
	corsRules := []BucketCORSRule{{
		ID:             "web-read",
		MaxAgeSeconds:  &maxAge,
		AllowedOrigins: []string{"https://example.com"},
		AllowedMethods: []string{"GET", "HEAD"},
		AllowedHeaders: []string{"Authorization", "*"},
		ExposeHeaders:  []string{"ETag"},
	}}
	lifecyclePrefix := "tmp/"
	lifecycleSizeGT := int64(1024)
	lifecycleSizeLT := int64(1048576)
	lifecycleDays := int64(30)
	lifecycleRules := []BucketLifecycleRule{
		{
			ID:      "expire-tmp",
			Enabled: true,
			Filter: &BucketLifecycleFilter{
				Prefix:                &lifecyclePrefix,
				ObjectSizeGreaterThan: &lifecycleSizeGT,
				ObjectSizeLessThan:    &lifecycleSizeLT,
			},
			Expiration: &BucketLifecycleExpiration{Days: &lifecycleDays},
		},
		{
			ID:                             "abort-tmp-mpu",
			Enabled:                        true,
			Filter:                         &BucketLifecycleFilter{Prefix: &lifecyclePrefix},
			AbortIncompleteMultipartUpload: &BucketLifecycleAbortIncompleteMPU{DaysAfterInitiation: 7},
		},
		{
			ID:         "archive-date",
			Enabled:    false,
			Expiration: &BucketLifecycleExpiration{Date: "2032-06-15"},
		},
	}
	updatedBucket, err := srv.httpClient.UpdateBucket(ctx, b1.ID, BucketUpdate{
		Quotas: &BucketQuotas{MaxSize: &maxSize, MaxObjects: &maxObjects},
		WebsiteAccess: &BucketWebsiteAccess{
			Enabled:       true,
			IndexDocument: &indexDoc,
			ErrorDocument: &errorDoc,
			RoutingRules:  &routingRules,
		},
		CORSRules:      &corsRules,
		LifecycleRules: &lifecycleRules,
	})
	if err != nil {
		t.Fatal(err)
	}
	if updatedBucket.Quotas.MaxSize == nil || *updatedBucket.Quotas.MaxSize != maxSize || updatedBucket.Quotas.MaxObjects == nil || *updatedBucket.Quotas.MaxObjects != maxObjects {
		t.Fatalf("quotas after set = %#v", updatedBucket.Quotas)
	}
	if !updatedBucket.WebsiteAccess || updatedBucket.WebsiteConfig == nil || updatedBucket.WebsiteConfig.IndexDocument != indexDoc ||
		updatedBucket.WebsiteConfig.ErrorDocument == nil || *updatedBucket.WebsiteConfig.ErrorDocument != errorDoc ||
		len(updatedBucket.WebsiteConfig.RoutingRules) != 2 ||
		updatedBucket.WebsiteConfig.RoutingRules[0].Redirect.HTTPRedirectCode == nil ||
		*updatedBucket.WebsiteConfig.RoutingRules[0].Redirect.HTTPRedirectCode != 302 ||
		updatedBucket.WebsiteConfig.RoutingRules[1].Redirect.Protocol != "https" ||
		updatedBucket.WebsiteConfig.RoutingRules[1].Redirect.HostName != "" ||
		updatedBucket.WebsiteConfig.RoutingRules[1].Redirect.HTTPRedirectCode == nil ||
		*updatedBucket.WebsiteConfig.RoutingRules[1].Redirect.HTTPRedirectCode != 302 {
		t.Fatalf("website after set = %v, %#v", updatedBucket.WebsiteAccess, updatedBucket.WebsiteConfig)
	}
	if len(updatedBucket.CORSRules) != 1 || updatedBucket.CORSRules[0].ID != "web-read" ||
		updatedBucket.CORSRules[0].MaxAgeSeconds == nil || *updatedBucket.CORSRules[0].MaxAgeSeconds != maxAge {
		t.Fatalf("corsRules after set = %#v", updatedBucket.CORSRules)
	}
	if len(updatedBucket.LifecycleRules) != 3 ||
		updatedBucket.LifecycleRules[0].ID != "expire-tmp" || !updatedBucket.LifecycleRules[0].Enabled ||
		updatedBucket.LifecycleRules[0].Filter == nil ||
		updatedBucket.LifecycleRules[0].Filter.Prefix == nil || *updatedBucket.LifecycleRules[0].Filter.Prefix != lifecyclePrefix ||
		updatedBucket.LifecycleRules[0].Filter.ObjectSizeGreaterThan == nil || *updatedBucket.LifecycleRules[0].Filter.ObjectSizeGreaterThan != lifecycleSizeGT ||
		updatedBucket.LifecycleRules[0].Filter.ObjectSizeLessThan == nil || *updatedBucket.LifecycleRules[0].Filter.ObjectSizeLessThan != lifecycleSizeLT ||
		updatedBucket.LifecycleRules[0].Expiration == nil || updatedBucket.LifecycleRules[0].Expiration.Days == nil || *updatedBucket.LifecycleRules[0].Expiration.Days != lifecycleDays ||
		updatedBucket.LifecycleRules[1].ID != "abort-tmp-mpu" || !updatedBucket.LifecycleRules[1].Enabled ||
		updatedBucket.LifecycleRules[1].Filter == nil || updatedBucket.LifecycleRules[1].Filter.Prefix == nil || *updatedBucket.LifecycleRules[1].Filter.Prefix != lifecyclePrefix ||
		updatedBucket.LifecycleRules[1].AbortIncompleteMultipartUpload == nil || updatedBucket.LifecycleRules[1].AbortIncompleteMultipartUpload.DaysAfterInitiation != 7 ||
		updatedBucket.LifecycleRules[2].ID != "archive-date" || updatedBucket.LifecycleRules[2].Enabled ||
		updatedBucket.LifecycleRules[2].Filter != nil ||
		updatedBucket.LifecycleRules[2].Expiration == nil || updatedBucket.LifecycleRules[2].Expiration.Date != "2032-06-15" {
		t.Fatalf("lifecycleRules after set = %#v", updatedBucket.LifecycleRules)
	}
	readbackBucket, err := srv.httpClient.GetBucketInfo(ctx, BucketReference{ID: b1.ID})
	if err != nil {
		t.Fatal(err)
	}
	if len(readbackBucket.LifecycleRules) != 3 || readbackBucket.LifecycleRules[0].ID != "expire-tmp" || readbackBucket.LifecycleRules[1].ID != "abort-tmp-mpu" || readbackBucket.LifecycleRules[2].ID != "archive-date" {
		t.Fatalf("lifecycleRules readback = %#v", readbackBucket.LifecycleRules)
	}

	// Clearing routingRules while keeping websiteAccess enabled must replace them with an empty slice.
	noRoutingRules := []BucketWebsiteRoutingRule{}
	clearedRouting, err := srv.httpClient.UpdateBucket(ctx, b1.ID, BucketUpdate{
		WebsiteAccess: &BucketWebsiteAccess{Enabled: true, IndexDocument: &indexDoc, RoutingRules: &noRoutingRules},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !clearedRouting.WebsiteAccess || clearedRouting.WebsiteConfig == nil || len(clearedRouting.WebsiteConfig.RoutingRules) != 0 || clearedRouting.WebsiteConfig.ErrorDocument != nil {
		t.Fatalf("website after clearing routingRules = %v, %#v", clearedRouting.WebsiteAccess, clearedRouting.WebsiteConfig)
	}

	// Clear quotas, websiteAccess, corsRules, and lifecycleRules.
	var noCORS []BucketCORSRule
	var noLifecycle []BucketLifecycleRule
	clearedBucket, err := srv.httpClient.UpdateBucket(ctx, b1.ID, BucketUpdate{
		Quotas:         &BucketQuotas{},
		WebsiteAccess:  &BucketWebsiteAccess{Enabled: false},
		CORSRules:      &noCORS,
		LifecycleRules: &noLifecycle,
	})
	if err != nil {
		t.Fatal(err)
	}
	if clearedBucket.Quotas.MaxSize != nil || clearedBucket.Quotas.MaxObjects != nil || clearedBucket.WebsiteAccess || clearedBucket.WebsiteConfig != nil || len(clearedBucket.CORSRules) != 0 || len(clearedBucket.LifecycleRules) != 0 {
		t.Fatalf("bucket after clear = %#v", clearedBucket)
	}

	// Invalid lifecycle date must fail with 400 InvalidRequest classified as ErrInvalidBucketConfig.
	invalidLifecycle := []BucketLifecycleRule{{
		Enabled:    true,
		Expiration: &BucketLifecycleExpiration{Date: "not-a-date"},
	}}
	_, invalidLifecycleErr := srv.httpClient.UpdateBucket(ctx, b1.ID, BucketUpdate{LifecycleRules: &invalidLifecycle})
	var invalidLifecycleAPI *APIError
	if !errors.Is(invalidLifecycleErr, ErrInvalidBucketConfig) || !errors.As(invalidLifecycleErr, &invalidLifecycleAPI) || invalidLifecycleAPI.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid lifecycle UpdateBucket() error = %#v, want 400 ErrInvalidBucketConfig", invalidLifecycleErr)
	}

	// Invalid CORS header must fail with 400 InvalidRequest classified as ErrInvalidBucketConfig.
	invalidCORS := []BucketCORSRule{{AllowedOrigins: []string{"*"}, AllowedMethods: []string{"GET"}, AllowedHeaders: []string{"bad header"}}}
	_, invalidCORSErr := srv.httpClient.UpdateBucket(ctx, b1.ID, BucketUpdate{CORSRules: &invalidCORS})
	var invalidCORSAPI *APIError
	if !errors.Is(invalidCORSErr, ErrInvalidBucketConfig) || !errors.As(invalidCORSErr, &invalidCORSAPI) || invalidCORSAPI.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid CORS UpdateBucket() error = %#v, want 400 ErrInvalidBucketConfig", invalidCORSErr)
	}

	keyID := "GK" + randomHex(t, 12)
	secret := randomHex(t, 32)
	if _, err := srv.httpClient.ImportKey(ctx, keyID, secret, "default/cfg-key"); err != nil {
		t.Fatal(err)
	}
	customName := "custom-key-name"
	expires := time.Date(2032, 6, 15, 12, 0, 0, 0, time.UTC)
	updatedKey, err := srv.httpClient.UpdateKey(ctx, keyID, UpdateKeyRequest{
		Name:       &customName,
		Allow:      &AccessKeyPermissions{CreateBucket: true},
		Expiration: &expires,
	})
	if err != nil {
		t.Fatal(err)
	}
	if updatedKey.Name != customName || !updatedKey.Permissions.CreateBucket || updatedKey.Expiration == nil || !updatedKey.Expiration.Equal(expires) {
		t.Fatalf("UpdateKey(set) = %#v", updatedKey)
	}
	updatedKey, err = srv.httpClient.UpdateKey(ctx, keyID, UpdateKeyRequest{
		Deny:         &AccessKeyPermissions{CreateBucket: true},
		NeverExpires: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if updatedKey.Permissions.CreateBucket || updatedKey.Expiration != nil {
		t.Fatalf("UpdateKey(clear) = %#v", updatedKey)
	}

	withLocal, err := srv.httpClient.AddBucketLocalAlias(ctx, b1.ID, keyID, "uploads")
	if err != nil || !slices.Contains(withLocal.LocalAliases, LocalAlias{AccessKeyID: keyID, Alias: "uploads"}) {
		t.Fatalf("AddBucketLocalAlias() = %#v, %v", withLocal, err)
	}
	// Adding the same local alias to the same bucket must be idempotent.
	if _, err := srv.httpClient.AddBucketLocalAlias(ctx, b1.ID, keyID, "uploads"); err != nil {
		t.Fatalf("idempotent AddBucketLocalAlias() error = %v", err)
	}
	// Adding the same local alias for the same key on a different bucket must fail with 400 InvalidRequest.
	_, conflictErr := srv.httpClient.AddBucketLocalAlias(ctx, b2.ID, keyID, "uploads")
	var conflictAPI *APIError
	if !errors.As(conflictErr, &conflictAPI) || conflictAPI.StatusCode != http.StatusBadRequest || conflictAPI.Code != "InvalidRequest" {
		t.Fatalf("conflicting AddBucketLocalAlias() error = %#v, want 400 InvalidRequest", conflictErr)
	}
	withoutLocal, err := srv.httpClient.RemoveBucketLocalAlias(ctx, b1.ID, keyID, "uploads")
	if err != nil || len(withoutLocal.LocalAliases) != 0 {
		t.Fatalf("RemoveBucketLocalAlias() = %#v, %v", withoutLocal, err)
	}
}

func TestContractGetCurrentAdminTokenInfo(t *testing.T) {
	srv := startLocalGarageServer(t)
	initializeSingleNode(t, srv)
	ctx := context.Background()

	// Static daemon admin token reports wildcard scope and nil ID.
	staticInfo, err := srv.httpClient.GetCurrentAdminTokenInfo(ctx)
	if err != nil {
		t.Fatalf("GetCurrentAdminTokenInfo(static) error = %v", err)
	}
	if staticInfo.ID != nil || staticInfo.Expired || !slices.Contains(staticInfo.Scope, "*") {
		t.Fatalf("static token info = %#v, want nil ID, non-expired, wildcard scope", staticInfo)
	}

	// Scoped dynamic token can inspect itself even without GetCurrentAdminTokenInfo in its scopes.
	wantScopes := []string{"ListBuckets", "GetBucketInfo"}
	created, err := srv.execClient.CreateAdminToken(ctx, "contract-preflight", wantScopes)
	if err != nil {
		t.Fatal(err)
	}
	scopedClient, err := NewHTTPClient(srv.httpClient.baseURL.String(), created.SecretToken, nil)
	if err != nil {
		t.Fatal(err)
	}
	scopedInfo, err := scopedClient.GetCurrentAdminTokenInfo(ctx)
	if err != nil {
		t.Fatalf("GetCurrentAdminTokenInfo(scoped) error = %v", err)
	}
	if scopedInfo.ID == nil || created.ID == nil || *scopedInfo.ID != *created.ID || scopedInfo.Name != "contract-preflight" || scopedInfo.Expired || !slices.Equal(scopedInfo.Scope, wantScopes) {
		t.Fatalf("scoped token info = %#v, want id=%v name=contract-preflight scope=%v", scopedInfo, created.ID, wantScopes)
	}

	// Invalid bearer token must fail with ErrAdminTokenRejected.
	badClient, err := NewHTTPClient(srv.httpClient.baseURL.String(), "invalid-token", nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = badClient.GetCurrentAdminTokenInfo(ctx)
	if !errors.Is(err, ErrAdminTokenRejected) {
		t.Fatalf("GetCurrentAdminTokenInfo(invalid) error = %#v, want %v", err, ErrAdminTokenRejected)
	}

	// Damaged bearer secret with a valid token ID must also fail with ErrAdminTokenRejected.
	damagedToken := created.SecretToken
	last := damagedToken[len(damagedToken)-1]
	if last == 'a' {
		damagedToken = damagedToken[:len(damagedToken)-1] + "b"
	} else {
		damagedToken = damagedToken[:len(damagedToken)-1] + "a"
	}
	damagedClient, err := NewHTTPClient(srv.httpClient.baseURL.String(), damagedToken, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = damagedClient.GetCurrentAdminTokenInfo(ctx)
	if !errors.Is(err, ErrAdminTokenRejected) {
		t.Fatalf("GetCurrentAdminTokenInfo(damaged) error = %#v, want %v", err, ErrAdminTokenRejected)
	}
}

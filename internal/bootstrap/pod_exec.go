// Package bootstrap implements first-layout bootstrap, admin token lifecycle, cleanup, and credential observation.
package bootstrap

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/artisanslopware/garage-controller/internal/garage"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/remotecommand"
	"k8s.io/streaming/pkg/httpstream"
	utilexec "k8s.io/utils/exec"
)

// PodExecRunner executes one command in a pinned Garage container.
type PodExecRunner struct {
	Client    kubernetes.Interface
	Config    *rest.Config
	Namespace string
	Pod       string
	Container string
}

// Run executes args while keeping stdout, stderr, and exit status separate.
func (r *PodExecRunner) Run(ctx context.Context, args []string, input io.Reader) (garage.ExecResult, error) {
	if r == nil || r.Client == nil || r.Config == nil || r.Namespace == "" || r.Pod == "" || r.Container == "" {
		return garage.ExecResult{}, fmt.Errorf("garage pod exec target is incomplete")
	}
	request := r.Client.CoreV1().RESTClient().Post().
		Resource("pods").
		Namespace(r.Namespace).
		Name(r.Pod).
		SubResource("exec")
	request.VersionedParams(&corev1.PodExecOptions{
		Container: r.Container,
		Command:   args,
		Stdin:     true,
		Stdout:    true,
		Stderr:    true,
		TTY:       false,
	}, scheme.ParameterCodec)
	wsExecutor, err := remotecommand.NewWebSocketExecutor(r.Config, http.MethodGet, request.URL().String())
	if err != nil {
		return garage.ExecResult{}, fmt.Errorf("create Garage pod exec websocket stream: %w", err)
	}
	spdyExecutor, err := remotecommand.NewSPDYExecutor(r.Config, http.MethodPost, request.URL())
	if err != nil {
		return garage.ExecResult{}, fmt.Errorf("create Garage pod exec SPDY stream: %w", err)
	}
	executor, err := remotecommand.NewFallbackExecutor(wsExecutor, spdyExecutor, func(err error) bool {
		return httpstream.IsUpgradeFailure(err) || httpstream.IsHTTPSProxyError(err)
	})
	if err != nil {
		return garage.ExecResult{}, fmt.Errorf("create Garage pod exec stream: %w", err)
	}
	var stdout, stderr bytes.Buffer
	err = executor.StreamWithContext(ctx, remotecommand.StreamOptions{
		Stdin:  input,
		Stdout: &stdout,
		Stderr: &stderr,
	})
	if err == nil {
		return garage.ExecResult{Stdout: stdout.Bytes(), Stderr: stderr.Bytes()}, nil
	}
	var exitError utilexec.ExitError
	if errors.As(err, &exitError) {
		return garage.ExecResult{Stdout: stdout.Bytes(), Stderr: stderr.Bytes(), ExitCode: exitError.ExitStatus()}, nil
	}
	return garage.ExecResult{}, fmt.Errorf("garage pod exec stream failed: %w", err)
}

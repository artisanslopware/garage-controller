// Package controller owns the reconciliation lifecycle for Garage resources.
package controller

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/artisanslopware/garage-controller/api/v1alpha1"
	"github.com/artisanslopware/garage-controller/internal/garage"
	"github.com/go-logr/logr"
	"golang.org/x/sync/errgroup"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlconfig "sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/log"
	ctrlmanager "sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/recorder"
)

// Controller owns the Kubernetes manager lifecycle for Garage resources.
type Controller struct {
	manager           ctrlmanager.Manager
	reconcileInterval time.Duration
}

// GarageClient combines the operations needed by the registered reconcilers.
type GarageClient interface {
	garage.Client
	garage.AccessKeyClient
	garage.BucketPermissionClient
	garage.LayoutClient
}

// AccessKeyDefaults supplies optional cluster-wide S3 settings for generated access key Secrets.
type AccessKeyDefaults struct {
	S3Endpoint string
	S3Region   string
}

// Options configures optional controller manager settings.
type Options struct {
	MetricsBindAddress string
	ReconcileInterval  time.Duration
}

// New creates a controller with a Kubernetes manager and the supplied logger.
func New(ctx context.Context, config *rest.Config, logger *slog.Logger, opts Options) (*Controller, error) {
	return newWithControllerOptions(ctx, config, logger, opts, ctrlconfig.Controller{})
}

func newWithControllerOptions(ctx context.Context, config *rest.Config, logger *slog.Logger, opts Options, ctrlOpts ctrlconfig.Controller) (*Controller, error) {
	apiScheme, err := newScheme()
	if err != nil {
		return nil, err
	}

	// Default empty bind address to "0" so controller-runtime does not fall back to :8080 and collide with probes.
	metricsBindAddress := opts.MetricsBindAddress
	if metricsBindAddress == "" {
		metricsBindAddress = "0"
	}

	manager, err := ctrlmanager.New(config, ctrlmanager.Options{
		Scheme:                 apiScheme,
		Logger:                 logr.FromSlogHandler(logger.Handler()),
		LeaderElection:         false,
		HealthProbeBindAddress: "0",
		Metrics:                server.Options{BindAddress: metricsBindAddress},
		Controller:             ctrlOpts,
	})
	if err != nil {
		return nil, err
	}
	// Register informers before manager startup so its cache sync covers all four resources.
	for _, obj := range []client.Object{
		&v1alpha1.GarageBucket{}, &v1alpha1.GarageAccessKey{},
		&v1alpha1.GarageBucketPermission{}, &v1alpha1.GarageLayout{},
	} {
		if _, err := manager.GetCache().GetInformer(ctx, obj); err != nil {
			return nil, controllerStartupError(err)
		}
	}
	return &Controller{
		manager:           manager,
		reconcileInterval: effectiveReconcileInterval(opts.ReconcileInterval),
	}, nil
}

// Reader returns the manager's cache-backed Kubernetes client reader.
func (c *Controller) Reader() client.Reader {
	return c.manager.GetClient()
}

// Activate attaches the resource handlers once a verified client is available.
// Informers replay their current objects to newly registered handlers.
func (c *Controller) Activate(api GarageClient, defaults AccessKeyDefaults) error {
	if api == nil {
		return errors.New("missing Garage client")
	}
	manager := c.manager
	if err := (&GarageBucketReconciler{
		Client:            manager.GetClient(),
		Garage:            api,
		APIReader:         manager.GetAPIReader(),
		Recorder:          manager.GetEventRecorder("garage-controller"),
		S3Endpoint:        defaults.S3Endpoint,
		ReconcileInterval: c.reconcileInterval,
	}).SetupWithManager(manager); err != nil {
		return err
	}
	if err := (&GarageAccessKeyReconciler{
		Client:            manager.GetClient(),
		APIReader:         manager.GetAPIReader(),
		Garage:            api,
		Recorder:          manager.GetEventRecorder("garage-controller"),
		Defaults:          defaults,
		ReconcileInterval: c.reconcileInterval,
	}).SetupWithManager(manager); err != nil {
		return err
	}
	if err := (&GarageBucketPermissionReconciler{
		Client:            manager.GetClient(),
		APIReader:         manager.GetAPIReader(),
		Garage:            api,
		Recorder:          manager.GetEventRecorder("garage-controller"),
		ReconcileInterval: c.reconcileInterval,
	}).SetupWithManager(manager); err != nil {
		return controllerStartupError(err)
	}
	if err := (&GarageLayoutReconciler{
		Client:            manager.GetClient(),
		Layout:            api,
		APIReader:         manager.GetAPIReader(),
		Recorder:          manager.GetEventRecorder("garage-controller"),
		ReconcileInterval: c.reconcileInterval,
	}).SetupWithManager(manager); err != nil {
		return err
	}

	return nil
}

func newScheme() (*runtime.Scheme, error) {
	apiScheme := runtime.NewScheme()
	if err := scheme.AddToScheme(apiScheme); err != nil {
		return nil, err
	}
	if err := v1alpha1.AddToScheme(apiScheme); err != nil {
		return nil, err
	}
	return apiScheme, nil
}

// Run starts the credential observer after the manager synchronizes its caches.
func (c *Controller) Run(ctx context.Context, observe func(context.Context) error) error {
	group, ctx := errgroup.WithContext(ctx)
	group.Go(func() error {
		if err := c.manager.Start(ctx); err != nil {
			return controllerStartupError(err)
		}
		if ctx.Err() == nil {
			return errors.New("controller manager stopped unexpectedly")
		}
		return nil
	})
	group.Go(func() error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-c.manager.Elected():
			return observe(ctx)
		}
	})
	return group.Wait()
}

func controllerStartupError(err error) error {
	if err == nil || errors.Is(err, context.Canceled) {
		return err
	}
	if strings.Contains(strings.ToLower(err.Error()), "no matches for kind") || strings.Contains(strings.ToLower(err.Error()), "the server could not find the requested resource") {
		return fmt.Errorf("kubernetes API discovery is missing a Garage CRD; install the chart CRDs and wait for Established before starting the controller: %w", err)
	}
	return err
}

const (
	readyConditionType         = "Ready"
	defaultReconcileInterval   = time.Hour
	blockedReconcileInterval   = 5 * time.Minute
	reconcileJitterFraction    = 0.05
	defaultFinalizerRPCTimeout = 5 * time.Second
	maxDiagnosticLength        = 32768
	maxEventNoteLength         = 1024
)

var reconcileJitterFloat64 = rand.Float64

func applyReconcileJitter(interval time.Duration) time.Duration {
	if interval <= time.Second {
		return time.Second
	}
	offset := (reconcileJitterFloat64()*2 - 1) * reconcileJitterFraction
	jittered := time.Duration(float64(interval) * (1 + offset))
	return max(jittered, time.Second)
}

type reconcileScheduleKind int

const (
	scheduleKindNone reconcileScheduleKind = iota
	scheduleKindDriftCheck
	scheduleKindBlocked
	scheduleKindImmediate
	scheduleKindAfter
	scheduleKindError
)

type reconcileSchedule struct {
	kind  reconcileScheduleKind
	delay time.Duration
	err   error
}

func scheduleNone() reconcileSchedule {
	return reconcileSchedule{kind: scheduleKindNone}
}

func scheduleDriftCheck() reconcileSchedule {
	return reconcileSchedule{kind: scheduleKindDriftCheck}
}

func scheduleDriftCheckBefore(deadline time.Duration) reconcileSchedule {
	return reconcileSchedule{kind: scheduleKindDriftCheck, delay: deadline}
}

func scheduleBlocked() reconcileSchedule {
	return reconcileSchedule{kind: scheduleKindBlocked}
}

func scheduleImmediate() reconcileSchedule {
	return reconcileSchedule{kind: scheduleKindImmediate}
}

func scheduleAfter(delay time.Duration) reconcileSchedule {
	return reconcileSchedule{kind: scheduleKindAfter, delay: delay}
}

func scheduleError(err error) reconcileSchedule {
	return reconcileSchedule{kind: scheduleKindError, err: err}
}

var immediateRequeue = ctrl.Result{RequeueAfter: time.Nanosecond}

func (s reconcileSchedule) result(reconcileInterval time.Duration) (ctrl.Result, error) {
	switch s.kind {
	case scheduleKindDriftCheck:
		interval := applyReconcileJitter(effectiveReconcileInterval(reconcileInterval))
		if s.delay > 0 {
			interval = min(interval, s.delay)
		}
		return ctrl.Result{RequeueAfter: interval}, nil
	case scheduleKindBlocked:
		return ctrl.Result{RequeueAfter: applyReconcileJitter(effectiveBlockedReconcileInterval(reconcileInterval))}, nil
	case scheduleKindImmediate:
		return immediateRequeue, nil
	case scheduleKindAfter:
		return ctrl.Result{RequeueAfter: s.delay}, nil
	case scheduleKindError:
		return ctrl.Result{}, s.err
	default:
		return ctrl.Result{}, nil
	}
}

type readyReport struct {
	status    metav1.ConditionStatus
	reason    string
	message   string
	emitEvent bool
}

func commitStatusUpdate(
	ctx context.Context,
	statusWriter client.SubResourceWriter,
	rec recorder.EventRecorder,
	obj client.Object,
	previousConditions []metav1.Condition,
	afterConditions []metav1.Condition,
	report readyReport,
	transitioned bool,
) error {
	if err := statusWriter.Update(ctx, obj); err != nil {
		return err
	}
	logReadyTransition(ctx, previousConditions, afterConditions)
	if report.emitEvent && transitioned {
		emitReadyEvent(rec, obj, report.status, report.reason, report.message)
	}
	return nil
}

func effectiveReconcileInterval(interval time.Duration) time.Duration {
	if interval <= 0 {
		return defaultReconcileInterval
	}
	return interval
}

func effectiveBlockedReconcileInterval(interval time.Duration) time.Duration {
	return min(effectiveReconcileInterval(interval), blockedReconcileInterval)
}

func finalizerRPCContext(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if timeout <= 0 {
		timeout = defaultFinalizerRPCTimeout
	}
	return context.WithTimeout(ctx, timeout)
}

func addFinalizer(ctx context.Context, c client.Client, obj client.Object, finalizer string) (bool, error) {
	before := obj.DeepCopyObject().(client.Object)
	if !controllerutil.AddFinalizer(obj, finalizer) {
		return false, nil
	}
	// Patch only metadata.finalizers with optimistic locking so spec field ownership stays untouched.
	if err := c.Patch(ctx, obj, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})); err != nil {
		return false, err
	}
	return true, nil
}

func releaseFinalizer(ctx context.Context, c client.Client, obj client.Object, finalizer string) error {
	return releaseFinalizers(ctx, c, obj, finalizer)
}

func releaseFinalizers(ctx context.Context, c client.Client, obj client.Object, finalizers ...string) error {
	before := obj.DeepCopyObject().(client.Object)
	removed := make([]string, 0, len(finalizers))
	for _, finalizer := range finalizers {
		if controllerutil.RemoveFinalizer(obj, finalizer) {
			removed = append(removed, finalizer)
		}
	}
	if len(removed) == 0 {
		return nil
	}
	if err := c.Patch(ctx, obj, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})); err != nil {
		return err
	}
	for _, finalizer := range removed {
		log.FromContext(ctx).Info("Finalizer released", "finalizer", finalizer)
	}
	return nil
}

func setReadyCondition(conditions *[]metav1.Condition, generation int64, status metav1.ConditionStatus, reason, message string) bool {
	prev := meta.FindStatusCondition(*conditions, readyConditionType)
	condition := metav1.Condition{
		Type:               readyConditionType,
		Status:             status,
		ObservedGeneration: generation,
		Reason:             reason,
		Message:            truncateDiagnostic(message),
	}
	transitioned := prev == nil || prev.Status != condition.Status || prev.Reason != condition.Reason || prev.Message != condition.Message
	meta.SetStatusCondition(conditions, condition)
	return transitioned
}

func emitReadyEvent(rec recorder.EventRecorder, obj runtime.Object, status metav1.ConditionStatus, reason, message string) {
	eventType := corev1.EventTypeWarning
	if status == metav1.ConditionTrue {
		eventType = corev1.EventTypeNormal
	}
	emitReconcileEvent(rec, obj, eventType, reason, message)
}

func emitReconcileEvent(rec recorder.EventRecorder, obj runtime.Object, eventType, reason, message string) {
	if rec != nil {
		rec.Eventf(obj, nil, eventType, reason, "Reconcile", "%s", truncateEventNote(message))
	}
}

func logReadyTransition(ctx context.Context, before, after []metav1.Condition) {
	current := meta.FindStatusCondition(after, readyConditionType)
	if current == nil {
		return
	}
	previous := meta.FindStatusCondition(before, readyConditionType)
	if previous != nil && previous.Status == current.Status && previous.Reason == current.Reason {
		return
	}
	log.FromContext(ctx).Info("Ready condition changed", "ready", current.Status, "reason", current.Reason)
}

func garageAPIErrorDetail(err error) string {
	return truncateDiagnostic(garage.ErrorDetail(err))
}

func garageAPIErrorMessage(err error) string {
	return truncateDiagnostic(fmt.Sprintf("Garage API request failed: %s", garageAPIErrorDetail(err)))
}

func truncateDiagnostic(message string) string {
	runes := []rune(message)
	if len(runes) <= maxDiagnosticLength {
		return message
	}
	return string(runes[:maxDiagnosticLength-3]) + "..."
}

func truncateEventNote(message string) string {
	if len(message) <= maxEventNoteLength {
		return message
	}
	const suffix = "..."
	limit := maxEventNoteLength - len(suffix)
	for limit > 0 && message[limit]&0xc0 == 0x80 {
		limit--
	}
	return message[:limit] + suffix
}

func permissionDependencyUpdate(e event.UpdateEvent) bool {
	return e.ObjectOld.GetDeletionTimestamp().IsZero() != e.ObjectNew.GetDeletionTimestamp().IsZero() ||
		readyDependencyID(e.ObjectOld) != readyDependencyID(e.ObjectNew)
}

func readyDependencyID(obj client.Object) string {
	if !obj.GetDeletionTimestamp().IsZero() {
		return ""
	}
	switch dep := obj.(type) {
	case *v1alpha1.GarageBucket:
		if dep.Status.ObservedGeneration == dep.Generation &&
			meta.IsStatusConditionTrue(dep.Status.Conditions, readyConditionType) &&
			dep.Status.Provisioning == nil &&
			validateGarageBucketStatus(&dep.Status) == nil {
			return dep.Status.BucketID
		}
	case *v1alpha1.GarageAccessKey:
		if dep.Status.ObservedGeneration == dep.Generation &&
			meta.IsStatusConditionTrue(dep.Status.Conditions, readyConditionType) &&
			validateGarageAccessKeyStatus(&dep.Status) == nil {
			return dep.Status.AccessKeyID
		}
	}
	return ""
}

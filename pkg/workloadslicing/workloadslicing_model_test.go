/*
Copyright The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package workloadslicing

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	testingclock "k8s.io/utils/clock/testing"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/constants"
	"sigs.k8s.io/kueue/pkg/controller/core/indexer"
	"sigs.k8s.io/kueue/pkg/features"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
	utiltestingapi "sigs.k8s.io/kueue/pkg/util/testing/v1beta2"
	"sigs.k8s.io/kueue/pkg/workload"
)

type modelState int

const (
	modelPending modelState = iota
	modelReserved
	modelAdmitted
	modelEvicted
)

func (s modelState) String() string {
	return [...]string{"pending", "reserved", "admitted", "evicted"}[s]
}

// modelSlice is one slice of a generated graph.
// replaces is the index of the slice it replaces, or -1.
// Names are shuffled, so the List of FinishReplacedWorkloadSlices, which orders by name, does not follow the chain.
type modelSlice struct {
	name       string
	replaces   int
	state      modelState
	inactive   bool
	reclaiming bool
}

type modelGraph struct {
	slices []modelSlice
	// sameSecond creates every slice in the same second, so normalizeActiveSlices gets them ordered by the tie-break, not by the chain.
	sameSecond    bool
	caller        int
	useMergePatch bool
	finisherName  string
	failPatchAt   int
	failFinishAt  int
}

func (g modelGraph) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s caller=%s sameSecond=%t mergePatch=%t failPatchAt=%d failFinishAt=%d:", g.finisherName, g.name(g.caller), g.sameSecond, g.useMergePatch, g.failPatchAt, g.failFinishAt)
	for _, s := range g.slices {
		fmt.Fprintf(&b, " %s{%s", s.name, s.state)
		if s.replaces >= 0 {
			fmt.Fprintf(&b, " replaces=%s", g.name(s.replaces))
		}
		if s.inactive {
			b.WriteString(" inactive")
		}
		if s.reclaiming {
			b.WriteString(" reclaiming")
		}
		b.WriteString("}")
	}
	return b.String()
}

func generateModelGraph(r *rand.Rand) modelGraph {
	n := 2 + r.IntN(4)
	g := modelGraph{caller: r.IntN(n), useMergePatch: r.IntN(2) == 0, sameSecond: r.IntN(2) == 0}
	names := r.Perm(n)
	for i := range n {
		s := modelSlice{name: fmt.Sprintf("w%d", names[i]), replaces: -1, state: modelState(r.IntN(4)), inactive: r.IntN(3) == 0}
		if i > 0 && r.IntN(4) != 0 {
			// Chains are the common shape, forks come from races.
			s.replaces = i - 1
			if r.IntN(3) == 0 {
				s.replaces = r.IntN(i)
			}
		}
		s.reclaiming = s.state == modelAdmitted && r.IntN(4) == 0
		g.slices = append(g.slices, s)
	}
	return g
}

func (g modelGraph) name(i int) string { return g.slices[i].name }

func (g modelGraph) objects(now time.Time) []client.Object {
	var objs []client.Object
	for i, s := range g.slices {
		created := now.Add(time.Duration(i) * time.Second)
		if g.sameSecond {
			created = now
		}
		w := utiltestingapi.MakeWorkload(s.name, "ns").Creation(created).Active(!s.inactive)
		if i > 0 {
			w.Annotation(kueue.WorkloadSliceNameAnnotation, g.name(0))
		}
		if s.replaces >= 0 {
			w.Annotation(WorkloadSliceReplacementFor, "ns/"+g.name(s.replaces))
		}
		if s.reclaiming {
			w.Annotation(constants.PartialPreemptionAnnotation, "true").
				PodSets(*utiltestingapi.MakePodSet(kueue.DefaultPodSetName, 3).Obj())
		}
		if s.state != modelPending {
			w.ReserveQuotaAt(utiltestingapi.MakeAdmission("cq").Obj(), now)
		}
		if s.state == modelAdmitted || s.state == modelEvicted {
			w.AdmittedAt(true, now)
		}
		if s.state == modelEvicted {
			w.EvictedAt(now)
		}
		obj := w.Obj()
		if s.reclaiming {
			obj.Status.Admission.PodSetAssignments[0].Count = new(int32(3))
			obj.Status.Admission.PodSetAssignments[0].PartialPreemption = &kueue.PodSetPartialPreemptionStatus{RetainedCount: new(int32(1))}
		}
		objs = append(objs, obj)
	}
	return objs
}

var errModelFault = errors.New("injected model fault")

// modelClient counts deactivations and finishes, fails the one at the configured position, and records the order of writes.
type modelClient struct {
	failPatchAt, failFinishAt int
	patches, finishes         int
	writes                    []string
}

// modelScheme is built once, because building a scheme per graph takes most of the run time.
var modelScheme = func() *runtime.Scheme {
	scheme := runtime.NewScheme()
	if err := kueue.AddToScheme(scheme); err != nil {
		panic(err)
	}
	return scheme
}()

func (m *modelClient) build(objs []client.Object) client.Client {
	finish := func(name string) error {
		m.finishes++
		if m.finishes == m.failFinishAt {
			return errModelFault
		}
		m.writes = append(m.writes, "finish "+name)
		return nil
	}
	return fake.NewClientBuilder().
		WithScheme(modelScheme).
		WithObjects(objs...).
		WithStatusSubresource(&kueue.Workload{}).
		WithIndex(&kueue.Workload{}, indexer.WorkloadSliceNameKey, indexer.IndexWorkloadSliceName).
		WithInterceptorFuncs(interceptor.Funcs{
			Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				m.patches++
				if m.patches == m.failPatchAt {
					return errModelFault
				}
				if err := c.Patch(ctx, obj, patch, opts...); err != nil {
					return err
				}
				m.writes = append(m.writes, "deactivate "+obj.GetName())
				return nil
			},
			Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				if err := c.Delete(ctx, obj, opts...); err != nil {
					return err
				}
				m.writes = append(m.writes, "delete "+obj.GetName())
				return nil
			},
			SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
				if err := finish(obj.GetName()); err != nil {
					return err
				}
				return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
			},
			SubResourceApply: func(ctx context.Context, c client.Client, subResource string, applyConfig runtime.ApplyConfiguration, opts ...client.SubResourceApplyOption) error {
				applied := &kueue.Workload{}
				if err := utiltesting.DecodeApplyConfiguration(applyConfig, applied); err != nil {
					return err
				}
				if err := finish(applied.Name); err != nil {
					return err
				}
				return utiltesting.TreatSSAAsStrategicMergeForApplyConfiguration(ctx, c, subResource, applyConfig, opts...)
			},
		}).
		Build()
}

// modelCall runs the finisher once on the slices that are not finished, and returns the copy its caller goes on with.
func (g modelGraph) modelCall(ctx context.Context, cl client.Client, now time.Time) (*kueue.Workload, bool, error) {
	clk := testingclock.NewFakeClock(now)
	if g.finisherName == "FinishReplacedWorkloadSlices" {
		caller := &kueue.Workload{}
		if err := cl.Get(ctx, types.NamespacedName{Namespace: "ns", Name: g.name(g.caller)}, caller); err != nil {
			if apierrors.IsNotFound(err) {
				return nil, false, nil
			}
			return nil, false, err
		}
		// The reconciler does not hand a finished workload to FinishReplacedWorkloadSlices.
		if workload.IsFinished(caller) {
			return nil, false, nil
		}
		return caller, true, FinishReplacedWorkloadSlices(ctx, cl, clk, caller)
	}
	listed := &kueue.WorkloadList{}
	if err := cl.List(ctx, listed); err != nil {
		return nil, false, err
	}
	notFinished := slices.DeleteFunc(listed.Items, func(wl kueue.Workload) bool { return workload.IsFinished(&wl) })
	// EnsureWorkloadSlices calls normalizeActiveSlices only with more than one slice.
	if len(notFinished) < 2 {
		return nil, false, nil
	}
	// The name stands in for the UID that FindNotFinishedWorkloads breaks a tie with.
	slices.SortFunc(notFinished, func(a, b kueue.Workload) int {
		if c := a.CreationTimestamp.Compare(b.CreationTimestamp.Time); c != 0 {
			return c
		}
		return strings.Compare(a.Name, b.Name)
	})
	got, err := normalizeActiveSlices(ctx, cl, clk, notFinished)
	return got, true, err
}

// checkModelInvariants reports the first broken invariant of the stored slices, judged against the activation the graph started with.
// A failed finish may leave a deactivated replacement whose predecessor is not finished, so that is checked only on a fault-free run.
func (g modelGraph) checkModelInvariants(ctx context.Context, cl client.Client, converged bool) (string, error) {
	stored := make(map[int]*kueue.Workload)
	for i := range g.slices {
		wl := &kueue.Workload{}
		if err := cl.Get(ctx, types.NamespacedName{Namespace: "ns", Name: g.name(i)}, wl); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return "", err
		}
		stored[i] = wl
	}
	// A finished slice no longer holds the Job, so whatever replaces it can take the Job over.
	finished := func(i int) bool { return i >= 0 && stored[i] != nil && workload.IsFinished(stored[i]) }
	// carries reports that the Job's deactivation reached slice i, either directly or through the slices it replaced that are finished.
	var carries func(i int) bool
	carries = func(i int) bool {
		return g.slices[i].inactive || (finished(g.slices[i].replaces) && carries(g.slices[i].replaces))
	}
	for i, wl := range stored {
		if g.slices[i].inactive && workload.IsActive(wl) {
			return fmt.Sprintf("%s was reactivated", g.name(i)), nil
		}
		p := g.slices[i].replaces
		if !workload.IsFinished(wl) && finished(p) && carries(p) && workload.IsActive(wl) {
			return fmt.Sprintf("%s is active and not finished, but %s it replaces is finished after the deactivation reached it", g.name(i), g.name(p)), nil
		}
		if converged && !g.slices[i].inactive && !workload.IsActive(wl) && (!finished(p) || !carries(p)) {
			return fmt.Sprintf("%s was deactivated, but no deactivated slice it replaces was finished", g.name(i)), nil
		}
	}
	return "", nil
}

// checkWriteOrder reports a deactivation that follows a finish or a deletion.
func checkWriteOrder(writes []string) string {
	first := slices.IndexFunc(writes, func(w string) bool { return !strings.HasPrefix(w, "deactivate ") })
	if first >= 0 && slices.ContainsFunc(writes[first:], func(w string) bool { return strings.HasPrefix(w, "deactivate ") }) {
		return fmt.Sprintf("a deactivation follows a finish or a deletion: %v", writes)
	}
	return ""
}

// modelCoverage counts the runs that reached each path, so a passing model also shows that it exercised them.
var modelCoverage = map[string]int{}

// runModelGraph returns the first violation of the graph, or "" if every invariant holds.
// A failure injected by the graph must be returned, must leave nothing finished if it hit a deactivation, and a fault-free retry must restore every invariant.
func runModelGraph(g modelGraph) (string, error) {
	ctx := ctrl.LoggerInto(context.Background(), logr.Discard())
	now := time.Now().Truncate(time.Second)
	mc := &modelClient{failPatchAt: g.failPatchAt, failFinishAt: g.failFinishAt}
	cl := mc.build(g.objects(now))

	got, called, err := g.modelCall(ctx, cl, now)
	injected := g.failPatchAt > 0 || g.failFinishAt > 0
	for _, path := range []struct {
		name    string
		reached bool
	}{
		{"called", called},
		{"deactivated", slices.ContainsFunc(mc.writes, func(w string) bool { return strings.HasPrefix(w, "deactivate ") })},
		{"deleted a withdrawn replacement", slices.ContainsFunc(mc.writes, func(w string) bool { return strings.HasPrefix(w, "delete ") })},
		{"failed a deactivation", g.failPatchAt > 0 && errors.Is(err, errModelFault)},
		{"failed a finish", g.failFinishAt > 0 && errors.Is(err, errModelFault)},
	} {
		if path.reached {
			modelCoverage[g.finisherName+": "+path.name]++
		}
	}
	switch {
	case err != nil && !errors.Is(err, errModelFault):
		return "", err
	case err != nil && !injected:
		return fmt.Sprintf("unexpected error: %v", err), nil
	case err == nil && called && injected && (mc.patches >= g.failPatchAt && g.failPatchAt > 0 || mc.finishes >= g.failFinishAt && g.failFinishAt > 0):
		return fmt.Sprintf("the injected failure was swallowed, writes: %v", mc.writes), nil
	}
	if v := checkWriteOrder(mc.writes); v != "" {
		return v, nil
	}
	if err != nil && g.failPatchAt > 0 && slices.ContainsFunc(mc.writes, func(w string) bool { return !strings.HasPrefix(w, "deactivate ") }) {
		return fmt.Sprintf("a failed deactivation left a finish or a deletion behind: %v", mc.writes), nil
	}
	if v, err := g.checkModelInvariants(ctx, cl, err == nil); v != "" || err != nil {
		return v, err
	}
	if err == nil && got != nil {
		stored := &kueue.Workload{}
		if err := cl.Get(ctx, client.ObjectKeyFromObject(got), stored); err == nil && workload.IsActive(got) != workload.IsActive(stored) {
			return fmt.Sprintf("the caller's copy of %s is active: %t, the stored one: %t", got.Name, workload.IsActive(got), workload.IsActive(stored)), nil
		}
	}
	if err == nil {
		return "", nil
	}

	mc.failPatchAt, mc.failFinishAt, mc.writes = 0, 0, nil
	if _, _, err := g.modelCall(ctx, cl, now); err != nil {
		return fmt.Sprintf("the retry after the injected failure: %v", err), nil
	}
	if v := checkWriteOrder(mc.writes); v != "" {
		return "the retry: " + v, nil
	}
	// A retry does not finish a slice whose replacement the failed reconcile already finished, which happens without deactivations too.
	// Such a slice keeps the deactivation it passed on, so only the safety invariants are checked after a failure.
	v, err := g.checkModelInvariants(ctx, cl, false)
	if v != "" {
		v = "after the retry: " + v
	}
	return v, err
}

// shrinkModelGraph drops what the violation does not need, so the reported graph is a minimal replay.
func shrinkModelGraph(g modelGraph) modelGraph {
	fails := func(c modelGraph) bool {
		v, err := runModelGraph(c)
		return v != "" || err != nil
	}
	for changed := true; changed; {
		changed = false
		var candidates []modelGraph
		for i := len(g.slices) - 1; i >= 0; i-- {
			referenced := slices.ContainsFunc(g.slices, func(s modelSlice) bool { return s.replaces == i })
			if !referenced && i != g.caller && len(g.slices) > 2 && i == len(g.slices)-1 {
				c := g
				c.slices = slices.Clone(g.slices[:i])
				candidates = append(candidates, c)
			}
			s := g.slices[i]
			for _, simpler := range []modelSlice{
				{name: s.name, replaces: -1, state: s.state, inactive: s.inactive, reclaiming: s.reclaiming},
				{name: s.name, replaces: s.replaces, state: s.state, reclaiming: s.reclaiming},
				{name: s.name, replaces: s.replaces, state: s.state, inactive: s.inactive},
				{name: s.name, replaces: s.replaces, state: modelAdmitted, inactive: s.inactive},
			} {
				if simpler != s {
					c := g
					c.slices = slices.Clone(g.slices)
					c.slices[i] = simpler
					candidates = append(candidates, c)
				}
			}
		}
		for _, c := range candidates {
			if fails(c) {
				g, changed = c, true
				break
			}
		}
	}
	return g
}

// TestWorkloadSlicesModel runs generated slice graphs through both places where a slice is finished as replaced.
// Every graph also runs once with a failure at each deactivation and each finish that its fault-free run performs.
func TestWorkloadSlicesModel(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.PartialPreemption, true)
	const graphs = 2000
	r := rand.New(rand.NewPCG(20391, 1216))
	runs := 0
	for range graphs {
		base := generateModelGraph(r)
		for _, finisherName := range []string{"FinishReplacedWorkloadSlices", "normalizeActiveSlices"} {
			g := base
			g.finisherName = finisherName
			features.SetFeatureGateDuringTest(t, features.WorkloadRequestUseMergePatch, g.useMergePatch)
			mc := &modelClient{}
			if _, _, err := g.modelCall(ctrl.LoggerInto(t.Context(), logr.Discard()), mc.build(g.objects(time.Now().Truncate(time.Second))), time.Now().Truncate(time.Second)); err != nil {
				t.Fatalf("The fault-free run of %v: %v", g, err)
			}
			variants := []modelGraph{g}
			for k := 1; k <= mc.patches; k++ {
				v := g
				v.failPatchAt = k
				variants = append(variants, v)
			}
			for k := 1; k <= mc.finishes; k++ {
				v := g
				v.failFinishAt = k
				variants = append(variants, v)
			}
			for _, v := range variants {
				runs++
				violation, err := runModelGraph(v)
				if err != nil {
					t.Fatalf("Running %v: %v", v, err)
				}
				if violation != "" {
					minimal := shrinkModelGraph(v)
					minimalViolation, _ := runModelGraph(minimal)
					t.Fatalf("Violation: %s\n  graph: %v\n  minimal replay: %v\n  minimal violation: %s", violation, v, minimal, minimalViolation)
				}
			}
		}
	}
	t.Logf("Checked %d graphs in %d runs, paths reached: %v", graphs, runs, modelCoverage)
}

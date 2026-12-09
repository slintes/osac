/*
Copyright 2026.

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

package controller

import (
	"context"
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	mcreconcile "sigs.k8s.io/multicluster-runtime/pkg/reconcile"

	osacv1alpha1 "github.com/osac-project/osac/osac-operator/api/v1alpha1"
	"github.com/osac-project/osac/osac-operator/internal/networktask"
	"github.com/osac-project/osac/osac-operator/pkg/aap"
)

type delayedProvisionAAP struct {
	*wlFakeAAP
	pending *aap.LaunchJobTemplateRequest
}

func (f *delayedProvisionAAP) LaunchJobTemplate(ctx context.Context, req aap.LaunchJobTemplateRequest) (*aap.LaunchJobTemplateResponse, error) {
	vars, _ := req.ExtraVars["osac_job_vars"].(map[string]any)
	if vars["task"] == computeInstanceProvisionTask {
		f.pending = &req
		return nil, context.DeadlineExceeded
	}
	return f.wlFakeAAP.LaunchJobTemplate(ctx, req)
}

var _ = Describe("ComputeInstance deletion with unresolved provisioning", func() {
	It("keeps the finalizer while a timed-out launch may still commit", Label("unresolved-provision-delete"), func() {
		name := fmt.Sprintf("unresolved-%d", time.Now().UnixNano())
		DeferCleanup(func() { deleteTenantInNamespace(ctx, "default", name) })
		createReadyTenant(ctx, "default", name)
		instance := &osacv1alpha1.ComputeInstance{
			ObjectMeta: metav1.ObjectMeta{
				Name: name, Namespace: "default", Annotations: map[string]string{osacTenantKey: name},
				Labels: map[string]string{osacComputeInstanceIDLabel: name},
			},
			Spec: newTestComputeInstanceSpec("test_template"),
		}
		Expect(k8sClient.Create(ctx, instance)).To(Succeed())
		key := client.ObjectKeyFromObject(instance)
		DeferCleanup(func() {
			if k8sClient.Get(ctx, key, instance) == nil {
				instance.Finalizers = nil
				_ = k8sClient.Update(ctx, instance)
				_ = k8sClient.Delete(ctx, instance)
			}
		})

		fake := &delayedProvisionAAP{wlFakeAAP: newWLFakeAAP()}
		clock := clocktesting.NewFakeClock(time.Now())
		r := newTestCIReconcilerWithFake(fake.wlFakeAAP, "", "default", "", time.Second)
		r.Client = k8sClient
		newEngine := func() *networktask.Engine {
			return networktask.New(k8sClient, k8sClient, fake, networktask.Config{Organization: "osac"}).WithClock(clock)
		}
		r.Engine = newEngine()
		request := mcreconcile.Request{Request: reconcile.Request{NamespacedName: key}}
		run := func() bool {
			_, reconcileErr := r.Reconcile(ctx, request)
			getErr := k8sClient.Get(ctx, key, instance)
			if apierrors.IsNotFound(getErr) {
				Expect(reconcileErr == nil || apierrors.IsConflict(reconcileErr) || apierrors.IsNotFound(reconcileErr)).To(BeTrue())
				return false
			}
			Expect(getErr).NotTo(HaveOccurred())
			Expect(reconcileErr).NotTo(HaveOccurred())
			return true
		}

		Expect(run()).To(BeTrue())
		Expect(fake.pending).NotTo(BeNil())
		entry := networktask.FindJob(instance.Status.Jobs, computeInstanceProvisionTask, osacv1alpha1.NetworkJobManagerNone)
		Expect(entry).NotTo(BeNil())
		Expect(entry.State).To(Equal(osacv1alpha1.NetworkJobStateRunning))
		Expect(entry.JobID).To(BeEmpty())

		r.Engine = newEngine() // Simulate operator restart.
		Expect(k8sClient.Delete(ctx, instance)).To(Succeed())
		Expect(run()).To(BeTrue()) // Start empty-discovery timer.
		clock.Step(networktask.LostLaunchTimeout)
		run()
		if len(fake.tasks()) > 0 {
			fake.finish(computeInstanceDeprovisionTask, "successful", "")
			clock.Step(2 * time.Second)
			run()
		}

		retained := k8sClient.Get(ctx, key, instance)
		_, err := fake.wlFakeAAP.LaunchJobTemplate(ctx, *fake.pending) // Late commit.
		Expect(err).NotTo(HaveOccurred())
		Expect(retained).To(Succeed(), "ComputeInstance disappeared before delayed provisioning resolved")
		Expect(instance.Finalizers).To(ContainElement(osacComputeInstanceFinalizer))
	})
})

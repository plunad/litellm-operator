/*
Copyright 2026 bitkaio LLC.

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
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	litellmv1alpha1 "github.com/PalenaAI/litellm-operator/api/v1alpha1"
)

// getCounter counts reads of one object. Every Reconcile starts by reading its
// CR, so this counts reconciles.
type getCounter struct {
	client.Client
	name  string
	count atomic.Int32
}

func (c *getCounter) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if key.Name == c.name {
		c.count.Add(1)
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

// A status write that re-triggers its own controller turns into a continuous
// loop once a pass over all the CRs takes longer than the one-second precision
// of lastSyncTime.
var _ = Describe("Reconcile triggers of the entity controllers", func() {
	const namespace = "status-events"

	// No such instance exists, so each reconcile writes a status and then waits
	// 30s: anything sooner was triggered by an event.
	ref := litellmv1alpha1.InstanceRef{Name: "missing"}
	meta := func(name string) metav1.ObjectMeta {
		return metav1.ObjectMeta{Name: name, Namespace: namespace}
	}

	BeforeEach(func() {
		err := k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}})
		Expect(client.IgnoreAlreadyExists(err)).To(Succeed())
	})

	DescribeTable("ignore status writes, and react to annotation, spec and deletion",
		func(obj client.Object, setup func(ctrl.Manager, client.Client) error) {
			mgr, err := ctrl.NewManager(cfg, ctrl.Options{
				Scheme:  k8sClient.Scheme(),
				Metrics: metricsserver.Options{BindAddress: "0"},
				Cache:   cache.Options{DefaultNamespaces: map[string]cache.Config{namespace: {}}},
			})
			Expect(err).NotTo(HaveOccurred())
			counter := &getCounter{Client: mgr.GetClient(), name: obj.GetName()}
			Expect(setup(mgr, counter)).To(Succeed())

			mgrCtx, stop := context.WithCancel(ctx)
			done := make(chan error, 1)
			go func() { done <- mgr.Start(mgrCtx) }()
			DeferCleanup(func() {
				stop()
				Eventually(done, 10*time.Second).Should(Receive(BeNil()))
			})

			// settled waits for the pending reconciles to finish and returns the count.
			settled := func() int32 {
				last, since := counter.count.Load(), time.Now()
				Eventually(func() bool {
					if now := counter.count.Load(); now != last {
						last, since = now, time.Now()
					}
					return last > 0 && time.Since(since) > time.Second
				}, 15*time.Second, 50*time.Millisecond).Should(BeTrue(), "reconciles never settled")
				return last
			}
			patch := func(body string) client.Patch { return client.RawPatch(types.MergePatchType, []byte(body)) }

			Expect(k8sClient.Create(ctx, obj)).To(Succeed())

			By("ignoring a status write")
			before := settled()
			Expect(k8sClient.Status().Patch(ctx, obj,
				patch(`{"status":{"lastSyncTime":"2020-01-01T00:00:00Z"}}`))).To(Succeed())
			Consistently(counter.count.Load, 2*time.Second, 50*time.Millisecond).Should(Equal(before))

			By("reacting to an annotation change, which config sync uses to force a re-sync")
			Expect(k8sClient.Patch(ctx, obj,
				patch(`{"metadata":{"annotations":{"`+AnnotationSyncHash+`":"stale"}}}`))).To(Succeed())
			Eventually(counter.count.Load, 5*time.Second).Should(BeNumerically(">", before))

			By("reacting to a spec change")
			before = settled()
			Expect(k8sClient.Patch(ctx, obj,
				patch(`{"spec":{"instanceRef":{"name":"also-missing"}}}`))).To(Succeed())
			Eventually(counter.count.Load, 5*time.Second).Should(BeNumerically(">", before))

			By("running the finalizer on deletion")
			settled()
			Expect(k8sClient.Delete(ctx, obj)).To(Succeed())
			Eventually(func() bool {
				return apierrors.IsNotFound(k8sClient.Get(ctx, client.ObjectKeyFromObject(obj), obj))
			}, 5*time.Second).Should(BeTrue())
		},
		Entry("LiteLLMTeam",
			&litellmv1alpha1.LiteLLMTeam{ObjectMeta: meta("team"),
				Spec: litellmv1alpha1.LiteLLMTeamSpec{InstanceRef: ref, TeamAlias: "team"}},
			func(mgr ctrl.Manager, c client.Client) error {
				return (&LiteLLMTeamReconciler{Client: c, Scheme: mgr.GetScheme()}).SetupWithManager(mgr)
			}),
		Entry("LiteLLMVirtualKey",
			&litellmv1alpha1.LiteLLMVirtualKey{ObjectMeta: meta("key"),
				Spec: litellmv1alpha1.LiteLLMVirtualKeySpec{InstanceRef: ref, KeyAlias: "key"}},
			func(mgr ctrl.Manager, c client.Client) error {
				return (&LiteLLMVirtualKeyReconciler{Client: c, Scheme: mgr.GetScheme()}).SetupWithManager(mgr)
			}),
		Entry("LiteLLMUser",
			&litellmv1alpha1.LiteLLMUser{ObjectMeta: meta("user"),
				Spec: litellmv1alpha1.LiteLLMUserSpec{InstanceRef: ref, UserID: "user"}},
			func(mgr ctrl.Manager, c client.Client) error {
				return (&LiteLLMUserReconciler{Client: c, Scheme: mgr.GetScheme()}).SetupWithManager(mgr)
			}),
		Entry("LiteLLMModel",
			&litellmv1alpha1.LiteLLMModel{ObjectMeta: meta("model"),
				Spec: litellmv1alpha1.LiteLLMModelSpec{InstanceRef: ref, ModelName: "model",
					LiteLLMParams: litellmv1alpha1.LiteLLMModelParams{Model: "openai/gpt-4o"}}},
			func(mgr ctrl.Manager, c client.Client) error {
				return (&LiteLLMModelReconciler{Client: c, Scheme: mgr.GetScheme()}).SetupWithManager(mgr)
			}),
		Entry("LiteLLMBudget",
			&litellmv1alpha1.LiteLLMBudget{ObjectMeta: meta("budget"),
				Spec: litellmv1alpha1.LiteLLMBudgetSpec{InstanceRef: ref}},
			func(mgr ctrl.Manager, c client.Client) error {
				return (&LiteLLMBudgetReconciler{Client: c, Scheme: mgr.GetScheme()}).SetupWithManager(mgr)
			}),
		Entry("LiteLLMOrganization",
			&litellmv1alpha1.LiteLLMOrganization{ObjectMeta: meta("org"),
				Spec: litellmv1alpha1.LiteLLMOrganizationSpec{InstanceRef: ref, OrganizationAlias: "org"}},
			func(mgr ctrl.Manager, c client.Client) error {
				return (&LiteLLMOrganizationReconciler{Client: c, Scheme: mgr.GetScheme()}).SetupWithManager(mgr)
			}),
		Entry("LiteLLMCustomer",
			&litellmv1alpha1.LiteLLMCustomer{ObjectMeta: meta("customer"),
				Spec: litellmv1alpha1.LiteLLMCustomerSpec{InstanceRef: ref, CustomerID: "customer"}},
			func(mgr ctrl.Manager, c client.Client) error {
				return (&LiteLLMCustomerReconciler{Client: c, Scheme: mgr.GetScheme()}).SetupWithManager(mgr)
			}),
		Entry("LiteLLMCredential",
			&litellmv1alpha1.LiteLLMCredential{ObjectMeta: meta("credential"),
				Spec: litellmv1alpha1.LiteLLMCredentialSpec{InstanceRef: ref, CredentialName: "credential",
					APIKeySecretRef: litellmv1alpha1.SecretKeyRef{Name: "missing", Key: "key"}}},
			func(mgr ctrl.Manager, c client.Client) error {
				return (&LiteLLMCredentialReconciler{Client: c, Scheme: mgr.GetScheme()}).SetupWithManager(mgr)
			}),
		Entry("LiteLLMGuardrail",
			&litellmv1alpha1.LiteLLMGuardrail{ObjectMeta: meta("guardrail"),
				Spec: litellmv1alpha1.LiteLLMGuardrailSpec{InstanceRef: ref, GuardrailName: "guardrail",
					Provider: "presidio", Mode: "pre_call"}},
			func(mgr ctrl.Manager, c client.Client) error {
				return (&LiteLLMGuardrailReconciler{Client: c, Scheme: mgr.GetScheme()}).SetupWithManager(mgr)
			}),
	)
})

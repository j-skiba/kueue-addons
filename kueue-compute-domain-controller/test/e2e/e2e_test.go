//go:build e2e

/*
Copyright 2026 Google LLC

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

package e2e

import (
	"context"
	"fmt"
	"os/exec"
	"slices"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	admissionv1 "k8s.io/api/admissionregistration/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	eventsv1 "k8s.io/api/events/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	nvv1beta1 "sigs.k8s.io/dra-driver-nvidia-gpu/api/nvidia.com/resource/v1beta1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/constants"
	utiltesting "github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/util/testing"
	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/test/utils"
)

// namespace where the project is deployed in
const namespace = "kueue-addons-system"

// serviceAccountName created for the project
const serviceAccountName = "kueue-compute-domain-controller-manager"

// metricsServiceName is the name of the metrics service of the project
const metricsServiceName = "kueue-compute-domain-controller-manager-metrics-service"

// metricsRoleBindingName is the name of the RBAC that will be created to allow get the metrics data
const metricsRoleBindingName = "kueue-compute-domain-metrics-binding"

// webhookServiceName is the name of the webhook service created by config/default.
const webhookServiceName = "kueue-compute-domain-webhook-service"

// mutatingWebhookConfigName is the name of the MutatingWebhookConfiguration created by config/default.
const mutatingWebhookConfigName = "kueue-compute-domain-mutating-webhook-configuration"

// webhookTestImage is a lightweight image used for webhook Pod creation tests.
const webhookTestImage = "registry.k8s.io/pause:3.10"

// trainerContainerName is the container name used for GPU/webhook test Pods.
const trainerContainerName = "trainer"

// existingClaimName is a pre-existing Pod ResourceClaim name preserved across webhook mutation.
const existingClaimName = "existing-claim"

// curlMetricsPodName is the pod name used to probe the controller metrics endpoint.
const curlMetricsPodName = "curl-metrics"

var _ = Describe("Manager", Ordered, func() {
	// Before running the tests, set up the environment by creating the namespace,
	// enforce the restricted security policy to the namespace, installing CRDs,
	// and deploying the controller.
	BeforeAll(func(ctx SpecContext) {
		By("creating manager namespace with restricted pod security policy")
		ns := &corev1.Namespace{
			Name: namespace,
			Labels: map[string]string{
				"pod-security.kubernetes.io/enforce": "restricted",
			},
		}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed(), "Failed to create manager namespace")

		By("installing CRDs")
		cmd := exec.Command("make", "install")
		_, err := utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred(), "Failed to install CRDs")

		By("deploying the controller-manager")
		cmd = exec.Command("make", "deploy", fmt.Sprintf("IMG=%s", managerImage))
		_, err = utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred(), "Failed to deploy the controller-manager")
	})

	// After all tests have been executed, clean up by undeploying the controller, uninstalling CRDs,
	// and deleting the namespace.
	AfterAll(func(ctx SpecContext) {
		By("undeploying the controller-manager")
		cmd := exec.Command("make", "undeploy", "ignore-not-found=true")
		_, err := utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred(), "Failed to undeploy the controller-manager")

		By("uninstalling CRDs")
		cmd = exec.Command("make", "uninstall", "ignore-not-found=true")
		_, err = utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred(), "Failed to uninstall CRDs")

		By("removing manager namespace")
		utils.ExpectObjectToBeDeleted(
			ctx, k8sClient,
			&corev1.Namespace{Name: namespace},
			true,
		)
	})

	// After each test, check for failures and collect logs, events,
	// and pod status for debugging.
	AfterEach(func(ctx SpecContext) {
		specReport := CurrentSpecReport()
		if !specReport.Failed() {
			return
		}

		controllerPod, podErr := findControllerPod(ctx)
		By("Fetching controller manager pod logs")
		if podErr != nil {
			_, _ = fmt.Fprintf(GinkgoWriter, "Failed to locate controller pod: %s\n", podErr)
		} else if controllerLogs, err := getPodLogs(ctx, namespace, controllerPod.Name, nil); err == nil {
			_, _ = fmt.Fprintf(GinkgoWriter, "Controller logs:\n%s\n", controllerLogs)
		} else {
			_, _ = fmt.Fprintf(GinkgoWriter, "Failed to get Controller logs: %s\n", err)
		}

		By("Fetching Kubernetes events")
		evList := &corev1.EventList{}
		if err := k8sClient.List(ctx, evList, client.InNamespace(namespace)); err == nil {
			slices.SortFunc(evList.Items, func(a, b corev1.Event) int {
				return a.LastTimestamp.Compare(b.LastTimestamp.Time)
			})
			_, _ = fmt.Fprintf(GinkgoWriter, "Kubernetes events:\n")
			for i := range evList.Items {
				ev := &evList.Items[i]
				_, _ = fmt.Fprintf(GinkgoWriter, "  %s %s %s/%s %s: %s\n",
					ev.LastTimestamp.Format(time.RFC3339),
					ev.Type, ev.InvolvedObject.Kind, ev.InvolvedObject.Name, ev.Reason, ev.Message)
			}
		} else {
			_, _ = fmt.Fprintf(GinkgoWriter, "Failed to get Kubernetes events: %s\n", err)
		}

		By("Fetching curl-metrics logs")
		if metricsOutput, err := getPodLogs(ctx, namespace, curlMetricsPodName, nil); err == nil {
			_, _ = fmt.Fprintf(GinkgoWriter, "Metrics logs:\n%s\n", metricsOutput)
		} else {
			_, _ = fmt.Fprintf(GinkgoWriter, "Failed to get curl-metrics logs: %s\n", err)
		}

		By("Fetching controller manager pod status")
		if podErr == nil {
			_, _ = fmt.Fprintf(GinkgoWriter, "Controller pod %s phase=%s conditions=%+v containerStatuses=%+v\n",
				controllerPod.Name, controllerPod.Status.Phase,
				controllerPod.Status.Conditions, controllerPod.Status.ContainerStatuses)
		}

		By("Fetching Kueue controller manager logs")
		kueuePods := &corev1.PodList{}
		if err := k8sClient.List(ctx, kueuePods,
			client.InNamespace("kueue-system"),
			client.MatchingLabels{"control-plane": "controller-manager"},
		); err == nil {
			for i := range kueuePods.Items {
				podName := kueuePods.Items[i].Name
				kueueLogs, logErr := getPodLogs(ctx, "kueue-system", podName, &corev1.PodLogOptions{
					TailLines: new(int64(100)),
				})
				if logErr == nil {
					_, _ = fmt.Fprintf(GinkgoWriter, "Kueue controller logs (%s):\n%s\n", podName, kueueLogs)
				} else {
					_, _ = fmt.Fprintf(GinkgoWriter, "Failed to get Kueue logs (%s): %s\n", podName, logErr)
				}
			}
		} else {
			_, _ = fmt.Fprintf(GinkgoWriter, "Failed to list Kueue controller pods: %s\n", err)
		}
	})

	SetDefaultEventuallyTimeout(2 * time.Minute)
	SetDefaultEventuallyPollingInterval(time.Second)

	Context("Manager", func() {
		It("should run successfully", func(ctx SpecContext) {
			By("validating that the controller-manager pod is running as expected")
			Eventually(func(g Gomega) {
				pod, err := findControllerPod(ctx)
				g.Expect(err).NotTo(HaveOccurred(), "Failed to retrieve controller-manager pod information")
				g.Expect(pod.Name).To(ContainSubstring("controller-manager"))
				g.Expect(pod.Status.Phase).To(Equal(corev1.PodRunning), "Incorrect controller-manager pod status")
			}).WithContext(ctx).Should(Succeed())
		})

		It("should ensure the metrics endpoint is serving metrics", func(ctx SpecContext) {
			By("creating a ClusterRoleBinding for the service account to allow access to metrics")
			crb := &rbacv1.ClusterRoleBinding{
				Name: metricsRoleBindingName,
				RoleRef: rbacv1.RoleRef{
					APIGroup: rbacv1.GroupName,
					Kind:     "ClusterRole",
					Name:     "kueue-compute-domain-metrics-reader",
				},
				Subjects: []rbacv1.Subject{
					{
						Kind:      rbacv1.ServiceAccountKind,
						Name:      serviceAccountName,
						Namespace: namespace,
					},
				},
			}
			Expect(k8sClient.Create(ctx, crb)).To(Succeed(), "Failed to create ClusterRoleBinding")
			DeferCleanup(func(ctx SpecContext) {
				utils.ExpectObjectToBeDeleted(ctx, k8sClient, crb, true)
			})

			By("validating that the metrics service is available")
			metricsSvc := &corev1.Service{}
			Expect(k8sClient.Get(
				ctx, client.ObjectKey{Namespace: namespace, Name: metricsServiceName}, metricsSvc,
			)).To(Succeed(), "Metrics service should exist")

			By("getting the service account token")
			var token string
			Eventually(func(g Gomega) {
				tr, err := k8sClientset.CoreV1().ServiceAccounts(namespace).CreateToken(
					ctx,
					serviceAccountName,
					&authenticationv1.TokenRequest{},
					metav1.CreateOptions{},
				)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(tr.Status.Token).NotTo(BeEmpty())
				token = tr.Status.Token
			}).WithContext(ctx).Should(Succeed())

			By("ensuring the controller pod is ready")
			var controllerPodName string
			Eventually(func(g Gomega) {
				pod, err := findControllerPod(ctx)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(isPodReady(pod)).To(BeTrue(), "Controller pod not ready")
				controllerPodName = pod.Name
			}, 3*time.Minute, time.Second).WithContext(ctx).Should(Succeed())

			By("verifying that the controller manager is serving the metrics server")
			Eventually(func(g Gomega) {
				output, err := getPodLogs(ctx, namespace, controllerPodName, nil)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(ContainSubstring("Serving metrics server"),
					"Metrics server not yet started")
			}, 3*time.Minute, time.Second).WithContext(ctx).Should(Succeed())

			// +kubebuilder:scaffold:e2e-metrics-webhooks-readiness

			By("creating the curl-metrics pod to access the metrics endpoint")
			curlCmd := fmt.Sprintf(
				"for i in $(seq 1 30); do "+
					"curl -v -k -H 'Authorization: Bearer %s' "+
					"https://%s.%s.svc.cluster.local:8443/metrics && exit 0 || sleep 2; "+
					"done; exit 1",
				token, metricsServiceName, namespace,
			)
			curlPod := &corev1.Pod{
				Name:      curlMetricsPodName,
				Namespace: namespace,
				Spec: corev1.PodSpec{
					RestartPolicy:      corev1.RestartPolicyNever,
					ServiceAccountName: serviceAccountName,
					Containers: []corev1.Container{
						{
							Name:    "curl",
							Image:   "curlimages/curl:latest",
							Command: []string{"/bin/sh", "-c"},
							Args:    []string{curlCmd},
							SecurityContext: &corev1.SecurityContext{
								ReadOnlyRootFilesystem:   new(true),
								AllowPrivilegeEscalation: new(false),
								Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
								RunAsNonRoot:             new(true),
								RunAsUser:                new(int64(1000)),
								SeccompProfile: &corev1.SeccompProfile{
									Type: corev1.SeccompProfileTypeRuntimeDefault,
								},
							},
						},
					},
				},
			}
			Expect(k8sClient.Create(ctx, curlPod)).To(Succeed(), "Failed to create curl-metrics pod")
			DeferCleanup(func(ctx SpecContext) {
				utils.ExpectObjectToBeDeleted(ctx, k8sClient, curlPod, true)
			})

			By("waiting for the curl-metrics pod to complete")
			Eventually(func(g Gomega) {
				got := &corev1.Pod{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(curlPod), got)).To(Succeed())
				g.Expect(got.Status.Phase).To(Equal(corev1.PodSucceeded), "curl pod in wrong status")
			}, 5*time.Minute, time.Second).WithContext(ctx).Should(Succeed())

			By("getting the metrics by checking curl-metrics logs")
			Eventually(func(g Gomega) {
				metricsOutput, err := getPodLogs(ctx, namespace, curlMetricsPodName, nil)
				g.Expect(err).NotTo(HaveOccurred(), "Failed to retrieve logs from curl pod")
				g.Expect(metricsOutput).NotTo(BeEmpty())
				g.Expect(metricsOutput).To(ContainSubstring("< HTTP/1.1 200 OK"))
			}, 2*time.Minute, time.Second).WithContext(ctx).Should(Succeed())
		})

		// +kubebuilder:scaffold:e2e-webhooks-checks

		It("should mutate and reject Pods via the mutating webhook", func(ctx SpecContext) {
			By("waiting for the MutatingWebhookConfiguration CA bundle and webhook endpoints to be ready")
			Eventually(func(g Gomega) {
				cfg := &admissionv1.MutatingWebhookConfiguration{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: mutatingWebhookConfigName}, cfg)).To(Succeed())
				g.Expect(cfg.Webhooks).NotTo(BeEmpty())
				for _, wh := range cfg.Webhooks {
					g.Expect(wh.ClientConfig.CABundle).NotTo(BeEmpty(), "CA bundle not yet injected for %s", wh.Name)
				}

				endpointSlices := &discoveryv1.EndpointSliceList{}
				g.Expect(k8sClient.List(ctx, endpointSlices,
					client.InNamespace(namespace),
					client.MatchingLabels{discoveryv1.LabelServiceName: webhookServiceName},
				)).To(Succeed())

				readyEndpoints := 0
				for i := range endpointSlices.Items {
					for j := range endpointSlices.Items[i].Endpoints {
						ep := &endpointSlices.Items[i].Endpoints[j]
						if (ep.Conditions.Ready == nil || *ep.Conditions.Ready) && len(ep.Addresses) > 0 {
							readyEndpoints++
						}
					}
				}
				g.Expect(readyEndpoints).To(BeNumerically(">", 0), "no ready webhook endpoints")
			}, 3*time.Minute, time.Second).Should(Succeed())

			ns := &corev1.Namespace{GenerateName: "compute-domain-e2e-wh-"}
			Expect(k8sClient.Create(ctx, ns)).To(Succeed())
			DeferCleanup(func(ctx SpecContext) {
				utils.ExpectObjectToBeDeleted(ctx, k8sClient, ns, true)
			})

			By("probing the Pod mutating webhook data path")
			Eventually(func(g Gomega) {
				probePod := utiltesting.MakePod("", ns.Name).
					GenerateName("webhook-probe-").
					Label(constants.PodComputeDomainLabel, "probe-template").
					Annotation(constants.PodContainersAnnotation, trainerContainerName).
					Container(trainerContainerName).
					Image(webhookTestImage).
					Obj()
				g.Expect(k8sClient.Create(ctx, probePod, client.DryRunAll)).To(Succeed())
				g.Expect(probePod.Spec.ResourceClaims).To(ContainElement(corev1.PodResourceClaim{
					Name:                      constants.PodResourceClaimName,
					ResourceClaimTemplateName: new("probe-template"),
				}))
			}, 2*time.Minute, time.Second).Should(Succeed())

			By("creating a labeled Pod and verifying ResourceClaimTemplate and container claim injection")
			labeledPod := utiltesting.MakePod("", ns.Name).
				GenerateName("mutated-pod-").
				Label(constants.PodComputeDomainLabel, "cd-e2e-template").
				Annotation(constants.PodContainersAnnotation, "gpu-init,trainer").
				PodResourceClaims(corev1.PodResourceClaim{
					Name:              existingClaimName,
					ResourceClaimName: new("preexisting-rc"),
				}).
				InitContainer("gpu-init").
				Container(trainerContainerName, corev1.ResourceClaim{Name: existingClaimName}).
				Container("sidecar").
				Image(webhookTestImage).
				Obj()
			Expect(k8sClient.Create(ctx, labeledPod)).To(Succeed())

			gotPod := &corev1.Pod{}
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(labeledPod), gotPod)).To(Succeed())
			Expect(gotPod.Spec.ResourceClaims).To(BeComparableTo([]corev1.PodResourceClaim{
				{
					Name:              existingClaimName,
					ResourceClaimName: new("preexisting-rc"),
				},
				{
					Name:                      constants.PodResourceClaimName,
					ResourceClaimTemplateName: new("cd-e2e-template"),
				},
			}))
			Expect(gotPod.Spec.InitContainers[0].Resources.Claims).To(BeComparableTo([]corev1.ResourceClaim{
				{Name: constants.PodResourceClaimName},
			}))
			Expect(gotPod.Spec.Containers[0].Resources.Claims).To(BeComparableTo([]corev1.ResourceClaim{
				{Name: existingClaimName},
				{Name: constants.PodResourceClaimName},
			}))
			Expect(gotPod.Spec.Containers[1].Resources.Claims).To(BeEmpty())

			By("verifying an unlabeled Pod bypasses the webhook")
			unlabeledPod := utiltesting.MakePod("", ns.Name).
				GenerateName("unlabeled-pod-").
				Container("app").
				Image(webhookTestImage).
				Obj()
			Expect(k8sClient.Create(ctx, unlabeledPod)).To(Succeed())
			gotUnlabeled := &corev1.Pod{}
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(unlabeledPod), gotUnlabeled)).To(Succeed())
			Expect(gotUnlabeled.Spec.ResourceClaims).To(BeEmpty())

			By("verifying a labeled Pod without the containers annotation is rejected")
			invalidPod := utiltesting.MakePod("", ns.Name).
				GenerateName("invalid-pod-").
				Label(constants.PodComputeDomainLabel, "cd-e2e-template").
				Container(trainerContainerName).
				Image(webhookTestImage).
				Obj()
			err := k8sClient.Create(ctx, invalidPod)
			Expect(err).To(HaveOccurred())
			Expect(apierrors.IsInvalid(err)).To(
				BeTrue(),
				"expected Invalid admission error, got: %v",
				err,
			)
			Expect(err.Error()).To(ContainSubstring("required when label"))

			By("verifying Pods in the excluded controller namespace bypass the webhook")
			excludedPod := utiltesting.MakePod("", namespace).
				GenerateName("excluded-ns-pod-").
				Label(constants.PodComputeDomainLabel, "cd-e2e-ignored").
				Container("app").
				Image(webhookTestImage).
				RestrictedSecurityContext().
				Obj()
			Expect(k8sClient.Create(ctx, excludedPod, client.DryRunAll)).To(Succeed())
			Expect(excludedPod.Spec.ResourceClaims).To(BeEmpty())
		})

		It("should reconcile the Active condition on AdmissionChecks", func(ctx SpecContext) {
			By("creating a managed AdmissionCheck without parameters")
			ac := utiltesting.MakeAdmissionCheck("compute-domain-e2e").
				ControllerName(constants.ControllerName).
				Obj()
			Expect(k8sClient.Create(ctx, ac)).To(Succeed())
			DeferCleanup(func(ctx SpecContext) {
				utils.ExpectObjectToBeDeleted(ctx, k8sClient, ac, true)
			})

			By("verifying Active becomes True")
			Eventually(func(g Gomega) {
				got := &kueue.AdmissionCheck{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(ac), got)).To(Succeed())
				cond := apimeta.FindStatusCondition(got.Status.Conditions, kueue.AdmissionCheckActive)
				g.Expect(cond).NotTo(BeNil())
				g.Expect(cond.Status).To(Equal(metav1.ConditionTrue))
				g.Expect(cond.Reason).To(Equal("Active"))
			}).Should(Succeed())

			By("setting spec.parameters on the AdmissionCheck")
			Eventually(func(g Gomega) {
				current := &kueue.AdmissionCheck{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(ac), current)).To(Succeed())
				current.Spec.Parameters = &kueue.AdmissionCheckParametersReference{
					APIGroup: "example.io",
					Kind:     "Config",
					Name:     "unsupported",
				}
				g.Expect(k8sClient.Update(ctx, current)).To(Succeed())
			}).Should(Succeed())

			By("verifying Active becomes False with ParametersNotSupported")
			Eventually(func(g Gomega) {
				got := &kueue.AdmissionCheck{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(ac), got)).To(Succeed())
				cond := apimeta.FindStatusCondition(got.Status.Conditions, kueue.AdmissionCheckActive)
				g.Expect(cond).NotTo(BeNil())
				g.Expect(cond.Status).To(Equal(metav1.ConditionFalse))
				g.Expect(cond.Reason).To(Equal("ParametersNotSupported"))
			}).Should(Succeed())
		})

		It("should admit a Kueue-managed Job with an activated ComputeDomain", func(ctx SpecContext) {
			const (
				rfName      = kueue.ResourceFlavorReference("gb200-e2e")
				acName      = kueue.AdmissionCheckReference("compute-domain-job-e2e")
				cqName      = kueue.ClusterQueueReference("gb200-cq-e2e")
				lqName      = "gb200-lq-e2e"
				jobName     = "train-job-e2e"
				gpuResource = corev1.ResourceName("nvidia.com/gpu")
			)
			gpuOne := corev1.ResourceList{gpuResource: resource.MustParse("1")}
			cpuSmall := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m")}

			By("creating Kueue queueing resources with the managed AdmissionCheck")
			rf := utiltesting.MakeResourceFlavor(string(rfName)).Obj()
			Expect(k8sClient.Create(ctx, rf)).To(Succeed())
			DeferCleanup(func(ctx SpecContext) {
				utils.ExpectObjectToBeDeleted(ctx, k8sClient, rf, true)
			})

			ac := utiltesting.MakeAdmissionCheck(string(acName)).
				ControllerName(constants.ControllerName).
				Obj()
			Expect(k8sClient.Create(ctx, ac)).To(Succeed())
			DeferCleanup(func(ctx SpecContext) {
				utils.ExpectObjectToBeDeleted(ctx, k8sClient, ac, true)
			})

			cq := utiltesting.MakeClusterQueue(string(cqName)).
				ResourceGroup(
					utiltesting.MakeFlavorQuotas(rfName).
						Resource(corev1.ResourceCPU, "8").
						Resource(corev1.ResourceMemory, "8Gi").
						Resource(gpuResource, "8").
						Obj(),
				).
				AdmissionCheckStrategy(kueue.AdmissionCheckStrategyRule{
					Name:      acName,
					OnFlavors: []kueue.ResourceFlavorReference{rfName},
				}).
				Obj()
			Expect(k8sClient.Create(ctx, cq)).To(Succeed())
			DeferCleanup(func(ctx SpecContext) {
				utils.ExpectObjectToBeDeleted(ctx, k8sClient, cq, true)
			})

			ns := &corev1.Namespace{GenerateName: "compute-domain-e2e-job-"}
			Expect(k8sClient.Create(ctx, ns)).To(Succeed())
			DeferCleanup(func(ctx SpecContext) {
				utils.ExpectObjectToBeDeleted(ctx, k8sClient, ns, true)
			})

			lq := utiltesting.MakeLocalQueue(lqName, ns.Name).ClusterQueue(cqName).Obj()
			Expect(k8sClient.Create(ctx, lq)).To(Succeed())

			By("waiting for AdmissionCheck and ClusterQueue to become Active")
			Eventually(func(g Gomega) {
				gotAC := &kueue.AdmissionCheck{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(ac), gotAC)).To(Succeed())
				g.Expect(apimeta.IsStatusConditionTrue(gotAC.Status.Conditions, kueue.AdmissionCheckActive)).To(BeTrue())

				gotCQ := &kueue.ClusterQueue{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(cq), gotCQ)).To(Succeed())
				g.Expect(apimeta.IsStatusConditionTrue(gotCQ.Status.Conditions, kueue.ClusterQueueActive)).To(BeTrue())
			}).Should(Succeed())

			By("submitting a suspended batch/v1 Job requesting GPUs to the LocalQueue")
			job := utiltesting.MakeJob(jobName, ns.Name).
				Queue(lqName).
				Suspend(true).
				Parallelism(2).
				Completions(2).
				InitContainer("gpu-init", nil, gpuOne).
				Container("trainer", gpuOne, gpuOne).
				Container("sidecar", cpuSmall, nil).
				Obj()
			Expect(k8sClient.Create(ctx, job)).To(Succeed())

			By("verifying Kueue creates the Workload and our controller creates an unactivated ComputeDomain")
			var gotWL kueue.Workload
			var createdCD nvv1beta1.ComputeDomain
			Eventually(func(g Gomega) {
				wlList := &kueue.WorkloadList{}
				g.Expect(k8sClient.List(
					ctx, wlList,
					client.InNamespace(ns.Name),
					client.MatchingLabels{"kueue.x-k8s.io/job-uid": string(job.UID)},
				)).To(Succeed())
				g.Expect(wlList.Items).To(HaveLen(1))
				gotWL = wlList.Items[0]
				g.Expect(apimeta.IsStatusConditionTrue(gotWL.Status.Conditions, kueue.WorkloadQuotaReserved)).To(BeTrue())

				cdList := &nvv1beta1.ComputeDomainList{}
				g.Expect(k8sClient.List(
					ctx, cdList,
					client.InNamespace(ns.Name),
					client.MatchingLabels{constants.WorkloadUIDLabel: string(gotWL.UID)},
				)).To(Succeed())
				g.Expect(cdList.Items).To(HaveLen(1))
				createdCD = cdList.Items[0]
				g.Expect(createdCD.Spec.NumNodes).To(Equal(0))
				g.Expect(createdCD.Spec.Channel).NotTo(BeNil())
				g.Expect(createdCD.Spec.Channel.AllocationMode).To(
					Equal(nvv1beta1.ComputeDomainChannelAllocationModeSingle),
				)
				g.Expect(createdCD.Spec.Channel.ResourceClaimTemplate.Name).To(Equal(createdCD.Name))
				g.Expect(createdCD.Annotations).NotTo(HaveKey(constants.ActivatedAnnotation))
				g.Expect(createdCD.OwnerReferences).To(HaveLen(1))
				g.Expect(createdCD.OwnerReferences[0].Kind).To(Equal("Workload"))
				g.Expect(createdCD.OwnerReferences[0].Name).To(Equal(gotWL.Name))
				g.Expect(createdCD.OwnerReferences[0].UID).To(Equal(gotWL.UID))
				g.Expect(createdCD.OwnerReferences[0].BlockOwnerDeletion).NotTo(BeNil())
				g.Expect(*createdCD.OwnerReferences[0].BlockOwnerDeletion).To(BeFalse())
			}).Should(Succeed())

			By("simulating the NVIDIA DRA driver creating the ResourceClaimTemplate for the ComputeDomain")
			rct := utiltesting.MakeResourceClaimTemplate(createdCD.Name, ns.Name).
				ComputeDomainUID(createdCD.UID).
				WorkloadTarget().
				Obj()
			Expect(k8sClient.Create(ctx, rct)).To(Succeed())

			By("verifying ComputeDomain activation, Workload admission, and Job PodSetUpdates propagation")
			Eventually(func(g Gomega) {
				gotCD := &nvv1beta1.ComputeDomain{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(&createdCD), gotCD)).To(Succeed())
				g.Expect(gotCD.Annotations).To(
					HaveKeyWithValue(constants.ActivatedAnnotation, Not(BeEmpty())),
				)

				latestWL := &kueue.Workload{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(&gotWL), latestWL)).To(Succeed())
				g.Expect(gotCD.Annotations[constants.ActivatedAnnotation]).NotTo(Equal(latestWL.ResourceVersion))
				g.Expect(apimeta.IsStatusConditionTrue(latestWL.Status.Conditions, kueue.WorkloadAdmitted)).To(BeTrue())
				g.Expect(latestWL.Status.AdmissionChecks).To(HaveLen(1))
				check := latestWL.Status.AdmissionChecks[0]
				g.Expect(check.Name).To(Equal(acName))
				g.Expect(check.State).To(Equal(kueue.CheckStateReady))
				g.Expect(check.PodSetUpdates).To(HaveLen(1))
				g.Expect(check.PodSetUpdates[0].Name).To(Equal(kueue.DefaultPodSetName))
				g.Expect(check.PodSetUpdates[0].Labels).To(
					HaveKeyWithValue(constants.PodComputeDomainLabel, createdCD.Name),
				)
				g.Expect(check.PodSetUpdates[0].Annotations).To(
					HaveKeyWithValue(constants.PodContainersAnnotation, "gpu-init,trainer"),
				)

				gotJob := &batchv1.Job{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(job), gotJob)).To(Succeed())
				g.Expect(gotJob.Spec.Suspend).NotTo(BeNil())
				g.Expect(*gotJob.Spec.Suspend).To(BeFalse())
				g.Expect(gotJob.Spec.Template.Labels).To(
					HaveKeyWithValue(constants.PodComputeDomainLabel, createdCD.Name),
				)
				g.Expect(gotJob.Spec.Template.Annotations).To(
					HaveKeyWithValue(constants.PodContainersAnnotation, "gpu-init,trainer"),
				)
			}).Should(Succeed())

			By("verifying Pods created for the admitted Job receive ResourceClaimTemplate injection")
			Eventually(func(g Gomega) {
				podList := &corev1.PodList{}
				g.Expect(k8sClient.List(
					ctx, podList,
					client.InNamespace(ns.Name),
					client.MatchingLabels{"job-name": jobName},
				)).To(Succeed())
				g.Expect(podList.Items).To(HaveLen(2))
				for i := range podList.Items {
					pod := &podList.Items[i]
					g.Expect(pod.Spec.ResourceClaims).To(ContainElement(corev1.PodResourceClaim{
						Name:                      constants.PodResourceClaimName,
						ResourceClaimTemplateName: new(createdCD.Name),
					}))
					g.Expect(pod.Spec.InitContainers).To(HaveLen(1))
					g.Expect(pod.Spec.InitContainers[0].Resources.Claims).To(ContainElement(
						corev1.ResourceClaim{Name: constants.PodResourceClaimName},
					))
					g.Expect(pod.Spec.Containers).To(HaveLen(2))
					g.Expect(pod.Spec.Containers[0].Name).To(Equal(trainerContainerName))
					g.Expect(pod.Spec.Containers[0].Resources.Claims).To(ContainElement(
						corev1.ResourceClaim{Name: constants.PodResourceClaimName},
					))
					g.Expect(pod.Spec.Containers[1].Name).To(Equal("sidecar"))
					g.Expect(pod.Spec.Containers[1].Resources.Claims).To(BeEmpty())
				}
			}).Should(Succeed())
		})

		It("should keep duplicate managed AdmissionChecks Pending and emit a Warning for a Job", func(ctx SpecContext) {
			const (
				rfName      = kueue.ResourceFlavorReference("gb200-dup-e2e")
				acName1     = kueue.AdmissionCheckReference("compute-domain-dup-1-e2e")
				acName2     = kueue.AdmissionCheckReference("compute-domain-dup-2-e2e")
				cqName      = kueue.ClusterQueueReference("gb200-dup-cq-e2e")
				lqName      = "gb200-dup-lq-e2e"
				jobName     = "dup-job-e2e"
				gpuResource = corev1.ResourceName("nvidia.com/gpu")
			)
			gpuOne := corev1.ResourceList{gpuResource: resource.MustParse("1")}

			By("creating Kueue resources with two managed AdmissionChecks")
			rf := utiltesting.MakeResourceFlavor(string(rfName)).Obj()
			Expect(k8sClient.Create(ctx, rf)).To(Succeed())
			DeferCleanup(func(ctx SpecContext) {
				utils.ExpectObjectToBeDeleted(ctx, k8sClient, rf, true)
			})

			ac1 := utiltesting.MakeAdmissionCheck(string(acName1)).
				ControllerName(constants.ControllerName).
				Obj()
			Expect(k8sClient.Create(ctx, ac1)).To(Succeed())
			DeferCleanup(func(ctx SpecContext) {
				utils.ExpectObjectToBeDeleted(ctx, k8sClient, ac1, true)
			})

			ac2 := utiltesting.MakeAdmissionCheck(string(acName2)).
				ControllerName(constants.ControllerName).
				Obj()
			Expect(k8sClient.Create(ctx, ac2)).To(Succeed())
			DeferCleanup(func(ctx SpecContext) {
				utils.ExpectObjectToBeDeleted(ctx, k8sClient, ac2, true)
			})

			cq := utiltesting.MakeClusterQueue(string(cqName)).
				ResourceGroup(
					utiltesting.MakeFlavorQuotas(rfName).
						Resource(corev1.ResourceCPU, "8").
						Resource(corev1.ResourceMemory, "8Gi").
						Resource(gpuResource, "8").
						Obj(),
				).
				AdmissionCheckStrategy(
					kueue.AdmissionCheckStrategyRule{
						Name:      acName1,
						OnFlavors: []kueue.ResourceFlavorReference{rfName},
					},
					kueue.AdmissionCheckStrategyRule{
						Name:      acName2,
						OnFlavors: []kueue.ResourceFlavorReference{rfName},
					},
				).
				Obj()
			Expect(k8sClient.Create(ctx, cq)).To(Succeed())
			DeferCleanup(func(ctx SpecContext) {
				utils.ExpectObjectToBeDeleted(ctx, k8sClient, cq, true)
			})

			ns := &corev1.Namespace{GenerateName: "compute-domain-e2e-dup-"}
			Expect(k8sClient.Create(ctx, ns)).To(Succeed())
			DeferCleanup(func(ctx SpecContext) {
				utils.ExpectObjectToBeDeleted(ctx, k8sClient, ns, true)
			})

			lq := utiltesting.MakeLocalQueue(lqName, ns.Name).ClusterQueue(cqName).Obj()
			Expect(k8sClient.Create(ctx, lq)).To(Succeed())

			By("waiting for both AdmissionChecks and the ClusterQueue to become Active")
			Eventually(func(g Gomega) {
				for _, ac := range []*kueue.AdmissionCheck{ac1, ac2} {
					gotAC := &kueue.AdmissionCheck{}
					g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(ac), gotAC)).To(Succeed())
					g.Expect(apimeta.IsStatusConditionTrue(gotAC.Status.Conditions, kueue.AdmissionCheckActive)).To(BeTrue())
				}
				gotCQ := &kueue.ClusterQueue{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(cq), gotCQ)).To(Succeed())
				g.Expect(apimeta.IsStatusConditionTrue(gotCQ.Status.Conditions, kueue.ClusterQueueActive)).To(BeTrue())
			}).Should(Succeed())

			By("submitting a suspended batch/v1 Job to the LocalQueue with duplicate managed checks")
			job := utiltesting.MakeJob(jobName, ns.Name).
				Queue(lqName).
				Suspend(true).
				Container("trainer", gpuOne, gpuOne).
				Obj()
			Expect(k8sClient.Create(ctx, job)).To(Succeed())

			By("verifying both checks stay Pending, Warning event is emitted, and Job stays suspended")
			Eventually(func(g Gomega) {
				wlList := &kueue.WorkloadList{}
				g.Expect(k8sClient.List(
					ctx, wlList,
					client.InNamespace(ns.Name),
					client.MatchingLabels{"kueue.x-k8s.io/job-uid": string(job.UID)},
				)).To(Succeed())
				g.Expect(wlList.Items).To(HaveLen(1))
				gotWL := wlList.Items[0]
				g.Expect(apimeta.IsStatusConditionTrue(gotWL.Status.Conditions, kueue.WorkloadQuotaReserved)).To(BeTrue())
				g.Expect(apimeta.IsStatusConditionTrue(gotWL.Status.Conditions, kueue.WorkloadAdmitted)).To(BeFalse())
				g.Expect(gotWL.Status.AdmissionChecks).To(HaveLen(2))
				for _, check := range gotWL.Status.AdmissionChecks {
					g.Expect(check.State).To(Equal(kueue.CheckStatePending))
					g.Expect(check.Message).To(ContainSubstring("multiple AdmissionChecks"))
				}

				cdList := &nvv1beta1.ComputeDomainList{}
				g.Expect(k8sClient.List(ctx, cdList, client.InNamespace(ns.Name))).To(Succeed())
				g.Expect(cdList.Items).To(BeEmpty())

				gotJob := &batchv1.Job{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(job), gotJob)).To(Succeed())
				g.Expect(gotJob.Spec.Suspend).NotTo(BeNil())
				g.Expect(*gotJob.Spec.Suspend).To(BeTrue())

				evList := &eventsv1.EventList{}
				g.Expect(k8sClient.List(ctx, evList, client.InNamespace(ns.Name))).To(Succeed())
				g.Expect(evList.Items).To(ContainElement(And(
					HaveField("Type", corev1.EventTypeWarning),
					HaveField("Reason", "DuplicateAdmissionChecks"),
					HaveField("Regarding.Name", gotWL.Name),
				)))
			}).Should(Succeed())
		})
	})
})

func findControllerPod(ctx context.Context) (*corev1.Pod, error) {
	pods := &corev1.PodList{}
	if err := k8sClient.List(
		ctx,
		pods,
		client.InNamespace(namespace),
		client.MatchingLabels{"control-plane": "controller-manager"},
	); err != nil {
		return nil, fmt.Errorf("listing controller-manager pods: %w", err)
	}
	var active []*corev1.Pod
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.DeletionTimestamp.IsZero() {
			active = append(active, pod)
		}
	}
	if len(active) != 1 {
		names := make([]string, len(active))
		for i, pod := range active {
			names[i] = pod.Name
		}
		return nil, fmt.Errorf("expected 1 active controller-manager pod, found %d: %v", len(active), names)
	}
	return active[0], nil
}

func getPodLogs(ctx context.Context, ns, name string, opts *corev1.PodLogOptions) (string, error) {
	if opts == nil {
		opts = &corev1.PodLogOptions{}
	}
	raw, err := k8sClientset.CoreV1().Pods(ns).GetLogs(name, opts).DoRaw(ctx)
	if err != nil {
		return "", fmt.Errorf("getting logs for pod %s/%s: %w", ns, name, err)
	}
	return string(raw), nil
}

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
	"os"
	"os/exec"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	nvv1beta1 "sigs.k8s.io/dra-driver-nvidia-gpu/api/nvidia.com/resource/v1beta1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/test/utils"
)

var (
	// managerImage is the manager image to be built and loaded for testing.
	managerImage = "example.com/kueue-compute-domain:v0.0.1"
	// shouldCleanupCertManager tracks whether CertManager was installed by this suite.
	shouldCleanupCertManager = false
	// k8sClient is a direct controller-runtime client connected to the e2e cluster.
	k8sClient client.Client
	// k8sClientset provides typed subresource APIs (Pod logs, TokenRequest, discovery) for e2e tests.
	k8sClientset kubernetes.Interface
)

// TestE2E runs the e2e test suite to validate the solution in an isolated environment.
// The default setup requires Kind, Kueue, and CertManager.
//
// To enable kubectl kuberc (use custom kubectl configurations), set: KUBECTL_KUBERC=true
// By default, kuberc is disabled to ensure consistent test behavior across different environments.
// To skip CertManager installation, set: CERT_MANAGER_INSTALL_SKIP=true
func TestE2E(t *testing.T) {
	RegisterFailHandler(Fail)
	_, _ = fmt.Fprintf(GinkgoWriter, "Starting kueue-compute-domain e2e test suite\n")
	RunSpecs(t, "e2e suite")
}

var _ = BeforeSuite(func(ctx SpecContext) {
	configureKubectlKubeRC()
	initK8sClient()
	verifyClusterPrerequisites(ctx)
	waitForKueueAvailability(ctx)

	By("building the manager image")
	cmd := exec.Command("make", "docker-build", fmt.Sprintf("IMG=%s", managerImage))
	_, err := utils.Run(cmd)
	ExpectWithOffset(1, err).NotTo(HaveOccurred(), "Failed to build the manager image")

	// TODO(user): If you want to change the e2e test vendor from Kind,
	// ensure the image is built and available, then remove the following block.
	By("loading the manager image on Kind")
	err = utils.LoadImageToKindClusterWithName(managerImage)
	ExpectWithOffset(1, err).NotTo(HaveOccurred(), "Failed to load the manager image into Kind")

	setupCertManager()
})

var _ = AfterSuite(func() {
	teardownCertManager()
})

// Disable kubectl kuberc by default for test isolation.
// This prevents local kubectl configurations from affecting test behavior.
// To enable kuberc, set: KUBECTL_KUBERC=true
func configureKubectlKubeRC() {
	if os.Getenv("KUBECTL_KUBERC") != "true" {
		By("disabling kubectl kuberc for test isolation")
		err := os.Setenv("KUBECTL_KUBERC", "false")
		ExpectWithOffset(1, err).NotTo(HaveOccurred(), "Failed to disable kubectl kuberc")
		_, _ = fmt.Fprintf(GinkgoWriter,
			"kubectl kuberc disabled for consistent test behavior (override with KUBECTL_KUBERC=true)\n")
	} else {
		_, _ = fmt.Fprintf(GinkgoWriter, "kubectl kuberc enabled (KUBECTL_KUBERC=true)\n")
	}
}

// setupCertManager installs CertManager if needed for webhook tests.
// Skips installation if CERT_MANAGER_INSTALL_SKIP=true or if already present.
func setupCertManager() {
	if os.Getenv("CERT_MANAGER_INSTALL_SKIP") == "true" {
		_, _ = fmt.Fprintf(GinkgoWriter, "Skipping CertManager installation (CERT_MANAGER_INSTALL_SKIP=true)\n")
		return
	}

	By("checking if CertManager is already installed")
	if isCertManagerCRDsInstalled() {
		_, _ = fmt.Fprintf(GinkgoWriter, "CertManager is already installed. Skipping installation.\n")
		return
	}

	// Mark for cleanup before installation to handle interruptions and partial installs.
	shouldCleanupCertManager = true

	By("installing CertManager")
	Expect(utils.InstallCertManager()).To(Succeed(), "Failed to install CertManager")
}

// teardownCertManager uninstalls CertManager if it was installed by setupCertManager.
// This ensures we only remove what we installed.
func teardownCertManager() {
	if !shouldCleanupCertManager {
		_, _ = fmt.Fprintf(GinkgoWriter, "Skipping CertManager cleanup (not installed by this suite)\n")
		return
	}

	By("uninstalling CertManager")
	Expect(utils.UninstallCertManager()).To(Succeed(), "Failed to uninstall CertManager")
}

// isCertManagerCRDsInstalled checks whether the cert-manager API group is registered in discovery.
func isCertManagerCRDsInstalled() bool {
	groups, err := k8sClientset.Discovery().ServerGroups()
	if err != nil {
		return false
	}
	for i := range groups.Groups {
		if groups.Groups[i].Name == "cert-manager.io" {
			return true
		}
	}
	return false
}

// verifyClusterPrerequisites checks that Kueue and the ComputeDomain CRD are installed
// in the target cluster (installed by `make setup-test-e2e`).
func verifyClusterPrerequisites(ctx context.Context) {
	By("checking that Kueue is installed")
	err := k8sClient.Get(ctx, types.NamespacedName{
		Namespace: "kueue-system",
		Name:      "kueue-controller-manager",
	}, &appsv1.Deployment{})
	ExpectWithOffset(1, apierrors.IsNotFound(err)).To(BeFalse(),
		"Kueue is not installed in the cluster; run 'make install-kueue' or 'make setup-test-e2e'")
	ExpectWithOffset(1, err).NotTo(HaveOccurred(), "Failed to check for Kueue")

	By("checking that the ComputeDomain CRD is installed")
	err = k8sClient.List(ctx, &nvv1beta1.ComputeDomainList{}, client.Limit(1))
	ExpectWithOffset(1, apimeta.IsNoMatchError(err)).To(BeFalse(),
		"ComputeDomain CRD is not installed in the cluster; run 'make install-compute-domain-crd' or 'make setup-test-e2e'")
	ExpectWithOffset(1, err).NotTo(HaveOccurred(), "Failed to check for ComputeDomain CRD")
}

func initK8sClient() {
	By("initializing Kubernetes client for the e2e cluster")
	cfg, err := ctrl.GetConfig()
	ExpectWithOffset(1, err).NotTo(HaveOccurred(), "Failed to load kubeconfig")

	scheme := runtime.NewScheme()
	ExpectWithOffset(1, clientgoscheme.AddToScheme(scheme)).To(Succeed())
	ExpectWithOffset(1, kueue.AddToScheme(scheme)).To(Succeed())
	ExpectWithOffset(1, nvv1beta1.AddToScheme(scheme)).To(Succeed())

	k8sClient, err = client.New(cfg, client.Options{Scheme: scheme})
	ExpectWithOffset(1, err).NotTo(HaveOccurred(), "Failed to create Kubernetes client")

	k8sClientset, err = kubernetes.NewForConfig(cfg)
	ExpectWithOffset(1, err).NotTo(HaveOccurred(), "Failed to create Kubernetes clientset")
}

// waitForKueueAvailability waits until the Kueue controller manager pods, webhook
// EndpointSlices, and webhook serving path are ready, matching upstream Kueue e2e checks.
func waitForKueueAvailability(ctx context.Context) {
	const (
		kueueNamespace          = "kueue-system"
		kueueDeploymentName     = "kueue-controller-manager"
		kueueWebhookServiceName = "kueue-webhook-service"
		kueueReadyTimeout       = 5 * time.Minute
		kueueReadyPollInterval  = time.Second
	)

	GinkgoHelper()
	key := types.NamespacedName{Namespace: kueueNamespace, Name: kueueDeploymentName}

	By(fmt.Sprintf("waiting for ready Kueue pods and webhook endpoints: %q", key))
	Eventually(func(g Gomega) {
		deployment := &appsv1.Deployment{}
		g.Expect(k8sClient.Get(ctx, key, deployment)).To(Succeed())
		desiredReplicas := int32(1)
		if deployment.Spec.Replicas != nil {
			desiredReplicas = *deployment.Spec.Replicas
		}
		g.Expect(desiredReplicas).To(BeNumerically(">", 0))
		g.Expect(deployment.Status.AvailableReplicas).To(Equal(desiredReplicas))

		selector, err := metav1.LabelSelectorAsSelector(deployment.Spec.Selector)
		g.Expect(err).NotTo(HaveOccurred())

		pods := &corev1.PodList{}
		g.Expect(k8sClient.List(ctx, pods,
			client.InNamespace(key.Namespace),
			client.MatchingLabelsSelector{Selector: selector},
		)).To(Succeed())

		readyPodIPs := sets.New[string]()
		for i := range pods.Items {
			pod := &pods.Items[i]
			if isPodReady(pod) && pod.DeletionTimestamp == nil && pod.Status.PodIP != "" {
				readyPodIPs.Insert(pod.Status.PodIP)
			}
		}
		g.Expect(readyPodIPs).To(HaveLen(int(desiredReplicas)))

		endpointSlices := &discoveryv1.EndpointSliceList{}
		g.Expect(k8sClient.List(ctx, endpointSlices,
			client.InNamespace(key.Namespace),
			client.MatchingLabels{discoveryv1.LabelServiceName: kueueWebhookServiceName},
		)).To(Succeed())

		endpointIPs := sets.New[string]()
		for i := range endpointSlices.Items {
			for j := range endpointSlices.Items[i].Endpoints {
				ep := &endpointSlices.Items[i].Endpoints[j]
				if ep.Conditions.Ready == nil || *ep.Conditions.Ready {
					endpointIPs.Insert(ep.Addresses...)
				}
			}
		}
		g.Expect(endpointIPs).To(Equal(readyPodIPs))
	}, kueueReadyTimeout, kueueReadyPollInterval).WithContext(ctx).Should(Succeed())

	By("probing the Kueue webhook data path")
	Eventually(func(g Gomega) {
		probeRF := &kueue.ResourceFlavor{
			GenerateName: "webhook-probe-",
		}
		g.Expect(k8sClient.Create(ctx, probeRF, client.DryRunAll)).To(Succeed())
	}, kueueReadyTimeout, kueueReadyPollInterval).WithContext(ctx).Should(Succeed())
}

func isPodReady(pod *corev1.Pod) bool {
	for i := range pod.Status.Conditions {
		if pod.Status.Conditions[i].Type == corev1.PodReady {
			return pod.Status.Conditions[i].Status == corev1.ConditionTrue
		}
	}
	return false
}

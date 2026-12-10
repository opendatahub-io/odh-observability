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

package e2e_test

import (
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"testing"
	"time"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/portforward"
	"k8s.io/client-go/transport/spdy"
	ctrlcfg "sigs.k8s.io/controller-runtime/pkg/client/config"
)

// startPodPortForward forwards an ephemeral loopback port to remotePort on the
// named pod and returns the local address plus a stop function. Every wait on
// the port-forwarder is bounded so a stalled SPDY upgrade cannot hang the test.
func startPodPortForward(t *testing.T, namespace, podName string, remotePort int) (string, func(), error) {
	t.Helper()

	config, err := ctrlcfg.GetConfig()
	if err != nil {
		return "", nil, fmt.Errorf("load kubeconfig for port-forward: %w", err)
	}
	clientset, err := kubernetes.NewForConfig(config)
	if err != nil {
		return "", nil, fmt.Errorf("create Kubernetes client for port-forward: %w", err)
	}
	requestURL := clientset.CoreV1().RESTClient().Post().
		Resource("pods").Name(podName).Namespace(namespace).SubResource("portforward").URL()
	transport, upgrader, err := spdy.RoundTripperFor(config)
	if err != nil {
		return "", nil, fmt.Errorf("create SPDY transport: %w", err)
	}
	dialer := spdy.NewDialer(upgrader, &http.Client{Transport: transport}, http.MethodPost, requestURL)
	stopChannel := make(chan struct{})
	readyChannel := make(chan struct{})
	forwarder, err := portforward.NewOnAddresses(
		dialer, []string{"127.0.0.1"}, []string{"0:" + strconv.Itoa(remotePort)},
		stopChannel, readyChannel, io.Discard, io.Discard,
	)
	if err != nil {
		return "", nil, fmt.Errorf("create port-forwarder: %w", err)
	}
	forwarderErrors := make(chan error, 1)
	go func() {
		forwarderErrors <- forwarder.ForwardPorts()
	}()

	// ForwardPorts may still be dialing the API server when stopChannel is
	// closed, so never wait for it without a bound.
	drainForwarder := func() {
		select {
		case err := <-forwarderErrors:
			if err != nil {
				t.Logf("port-forward stopped with error: %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Log("timed out waiting for port-forward to stop")
		}
	}

	select {
	case <-readyChannel:
	case err := <-forwarderErrors:
		return "", nil, fmt.Errorf("start port-forward: %w", err)
	case <-time.After(30 * time.Second):
		close(stopChannel)
		drainForwarder()
		return "", nil, errors.New("timed out waiting for port-forward readiness")
	}

	ports, err := forwarder.GetPorts()
	if err != nil {
		close(stopChannel)
		drainForwarder()
		return "", nil, fmt.Errorf("get forwarded port: %w", err)
	}
	if len(ports) != 1 {
		close(stopChannel)
		drainForwarder()
		return "", nil, fmt.Errorf("expected one forwarded port, got %d", len(ports))
	}
	stop := func() {
		close(stopChannel)
		drainForwarder()
	}
	return net.JoinHostPort("127.0.0.1", strconv.Itoa(int(ports[0].Local))), stop, nil
}

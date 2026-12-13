package emulator

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

// Kube talks to the Kubernetes API with the pod's service account: it may get and patch
// one HPA and scale the Kafka and PostgreSQL deployments (see the Role in deploy/k8s).
type Kube struct {
	c       *http.Client
	baseURL string
	token   func() (string, error)
}

// NewInClusterKube returns a client for the API server of the cluster the pod runs in.
func NewInClusterKube() *Kube {
	pool := x509.NewCertPool()
	if ca, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"); err == nil {
		pool.AppendCertsFromPEM(ca)
	}
	return &Kube{
		c:       &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}}},
		baseURL: "https://" + os.Getenv("KUBERNETES_SERVICE_HOST") + ":" + os.Getenv("KUBERNETES_SERVICE_PORT"),
		token: func() (string, error) {
			b, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/token")
			if err != nil {
				return "", fmt.Errorf("no service account token: %w", err)
			}
			return strings.TrimSpace(string(b)), nil
		},
	}
}

// NewKube returns a client for baseURL with a fixed token (tests).
func NewKube(c *http.Client, baseURL, token string) *Kube {
	return &Kube{c: c, baseURL: baseURL, token: func() (string, error) { return token, nil }}
}

// HPA gets (patch == nil) or merge-patches the HPA.
func (k *Kube) HPA(ctx context.Context, namespace, name string, patch any) (map[string]any, error) {
	return k.do(ctx, "/apis/autoscaling/v2/namespaces/"+namespace+"/horizontalpodautoscalers/"+name, patch)
}

// Scale sets a deployment's replica count.
func (k *Kube) Scale(ctx context.Context, namespace, name string, replicas int) error {
	_, err := k.do(ctx, "/apis/apps/v1/namespaces/"+namespace+"/deployments/"+name+"/scale",
		map[string]any{"spec": map[string]any{"replicas": replicas}})
	return err
}

func (k *Kube) do(ctx context.Context, path string, patch any) (map[string]any, error) {
	tok, err := k.token()
	if err != nil {
		return nil, err
	}
	url := k.baseURL + path
	method := http.MethodGet
	var body io.Reader
	if patch != nil {
		b, _ := json.Marshal(patch)
		body, method = bytes.NewReader(b), http.MethodPatch
	}
	req, err := http.NewRequestWithContext(ctx, method, url, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Content-Type", "application/merge-patch+json")
	resp, err := k.c.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("kubernetes %d: %v", resp.StatusCode, out["message"])
	}
	return out, nil
}

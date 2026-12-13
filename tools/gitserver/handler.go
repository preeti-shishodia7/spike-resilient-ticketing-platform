package main

import (
	"context"
	"net/http"
	"net/http/cgi"
	"os"
	"os/exec"
	"strings"
)

// gitServer is a tiny in-cluster Git host (git http-backend over CGI). Argo CD pulls
// the deploy manifests from it, so the GitOps loop works without GitHub.
func gitServer(ctx context.Context, root string) (http.Handler, error) {
	repo := root + "/deploy.git"
	if _, err := os.Stat(repo); err != nil {
		for _, args := range [][]string{
			{"init", "--bare", "--initial-branch=main", repo},
			{"-C", repo, "config", "http.receivepack", "true"},
		} {
			if out, err := exec.CommandContext(ctx, "git", args...).CombinedOutput(); err != nil {
				return nil, &gitError{out: string(out), err: err}
			}
		}
	}
	h := &cgi.Handler{Path: "/usr/libexec/git-core/git-http-backend", Env: []string{"GIT_PROJECT_ROOT=" + root, "GIT_HTTP_EXPORT_ALL=1"}}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/deploy.git") {
			http.NotFound(w, r)
			return
		}
		h.ServeHTTP(w, r)
	}), nil
}

type gitError struct {
	out string
	err error
}

func (e *gitError) Error() string { return "git init: " + e.err.Error() + ": " + e.out }

<!--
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
-->

# Running a First Goal Against a Real Repository

This runbook guides maintainers from a deployed `ao` instance to a first pull request on a real repository.

## Prerequisites

Prepare a Kubernetes cluster with agent-sandbox installed.
Deploy the `ao` control plane using `deploy-to-kube` against your target cluster context:

```bash
IMAGE_PREFIX=<your-registry-prefix> ./dev/tasks/deploy-to-kube --only ao
```

The script deploys the `ao` Deployment and Service in the `ao-system` namespace.
It also configures the `ao-sandboxes` namespace for sandbox execution.

Run `./dev/tasks/setup-secrets` to create or update the `ao-forge`, `ao-web-auth`, and optional `ao-model-keys` Secrets in `ao-system`:

```bash
./dev/tasks/setup-secrets
```

Pass `--only forge`, `--only web-auth`, or `--only model-keys` to configure a subset of Secrets, or create them manually with `kubectl` as shown below.

Provide model credentials to the control plane.
Create the `ao-model-keys` Secret in the `ao-system` namespace.
For Gemini, provide `GEMINI_API_KEY`:

```bash
kubectl create secret generic ao-model-keys \
  -n ao-system \
  --from-literal=GEMINI_API_KEY="<api-key>"
```

For OpenAI or other non-Gemini OpenAI-compatible endpoints, provide both `OPENAI_API_KEY` and `OPENAI_BASE_URL`.
When `OPENAI_BASE_URL` is unset, `ao` defaults to the Gemini endpoint at `https://generativelanguage.googleapis.com/v1beta/openai`.
For OpenAI, set `OPENAI_BASE_URL` to `https://api.openai.com/v1`:

```bash
kubectl create secret generic ao-model-keys \
  -n ao-system \
  --from-literal=OPENAI_API_KEY="<api-key>" \
  --from-literal=OPENAI_BASE_URL="<endpoint-url>"
```

Alternatively, on Google Kubernetes Engine you can configure Vertex AI with Workload Identity to avoid cluster Secrets.

Provide forge credentials so the control plane can push branches and open pull requests.
Use either a GitHub App (recommended) or a personal access token in the `ao-forge` Secret in `ao-system`.

For a GitHub App, create an app under **Settings > Developer settings > GitHub Apps** with **Contents: Read and write**, **Pull requests: Read and write**, and **Checks: Read-only** repository permissions.
The **Checks: Read-only** permission lets sessions inspect CI check runs and line-level check-run annotations through `get_pull_request`.
It also lets the pull request poller wake sessions waiting on open pull requests when CI check runs change.
Without it, `get_pull_request` omits check runs and annotations when GitHub returns HTTP 403 or 404.
The pull request poller also skips check-run updates when check-run queries fail.
Generate a private key (`.pem` file), install the app on your target repositories, and store its credentials in `ao-forge`:

```bash
kubectl create secret generic ao-forge \
  -n ao-system \
  --from-literal=GITHUB_APP_ID="<app-id>" \
  --from-file=GITHUB_APP_PRIVATE_KEY="<path-to-key.pem>"
```

The control plane mints short-lived per-repository installation tokens automatically.
When `GITHUB_APP_ID` is unset, `ao` falls back to `GITHUB_TOKEN`:

```bash
kubectl create secret generic ao-forge \
  -n ao-system \
  --from-literal=GITHUB_TOKEN="<token>"
```

Configure the repository list and model in the `ao-config` ConfigMap:

```bash
kubectl -n ao-system patch configmap ao-config --type=merge -p '{
  "data": {
    "AO_REPOS": "<repo-url>",
    "OPENAI_MODEL": "<model-name>"
  }
}'
kubectl -n ao-system rollout restart deploy/ao
```

Set `AO_REPOS` to the URL of your fork.
Set `OPENAI_MODEL` to the model name for the agent.

## Web UI Authentication

Production deployments require authentication for the web UI.
Configure GitHub sign-in through OAuth:

1. Create a GitHub OAuth App in GitHub under **Settings > Developer settings > OAuth Apps > New OAuth App**.
   Set the **Authorization callback URL** to `<public URL>/auth/github/callback` (for example, `https://ao.example.com/auth/github/callback`).
   Note the Client ID and generate a Client Secret.

2. Create the `ao-web-auth` Secret in the `ao-system` namespace, generating a session key of at least 32 bytes:

```bash
kubectl create secret generic ao-web-auth \
  -n ao-system \
  --from-literal=AO_GITHUB_CLIENT_ID="<client-id>" \
  --from-literal=AO_GITHUB_CLIENT_SECRET="<client-secret>" \
  --from-literal=AO_SESSION_KEY="$(openssl rand -hex 32)"
```

3. Set `AO_PUBLIC_URL` and the allowed GitHub users in the `ao-config` ConfigMap:

```bash
kubectl -n ao-system patch configmap ao-config --type=merge -p '{
  "data": {
    "AO_PUBLIC_URL": "https://<public-url>",
    "AO_GITHUB_ALLOWED_USERS": "<github-login1>,<github-login2>"
  }
}'
kubectl -n ao-system rollout restart deploy/ao
```

4. Sign in by navigating to `<public URL>`.
   If you access the web UI through `kubectl port-forward` on `http://localhost:8080`, set both `AO_PUBLIC_URL` and the GitHub OAuth App callback base URL to `http://localhost:8080`.
   The browser completes the GitHub OAuth authorization flow and signs in users listed in `AO_GITHUB_ALLOWED_USERS`.

## Writing a First Goal

A goal defines a task for the coding agent.
Create a goal file at `.goals/<name>.md` in your repository fork.
The file name without the `.md` extension becomes the goal name.
Add YAML front matter at the top of the file to configure execution settings.
Specify a `verify` command that validates candidate changes.
The verify command must exit 0 for a candidate to succeed.
Specify `budget.maxDuration` to cap the execution time of each run.
Goals use the `on-change` schedule by default.
The scheduler triggers a run whenever the goal file changes or the base commit advances.
Write instructions for the agent in the Markdown body below the front matter.

```markdown
---
verify: make test
budget:
  maxDuration: 30m
---

# Fix flaky cache tests

Investigate and fix failing or flaky tests in the cache package.
Run the test suite to verify your changes.
```

Commit this file and push it to the default branch of your fork.

Ensure the sandbox container image contains all tools required by your verify command.
The default toolbox image in `SANDBOX_IMAGE` provides Debian with git, curl, bash, and process tools.
It does not provide language compilers or build runtimes.
Use `sandbox-go` for Go repositories, and build your own for other toolchains.
Update `SANDBOX_IMAGE` in the `ao-config` ConfigMap with your image reference:

```bash
kubectl -n ao-system patch configmap ao-config --type=merge -p '{
  "data": {
    "SANDBOX_IMAGE": "<custom-sandbox-image>"
  }
}'
kubectl -n ao-system rollout restart deploy/ao
```

## What Happens Next and How to Watch It

The syncer polls registered repositories roughly once every minute to fetch `.goals/` and update each repository's head commit in the state store.
The scheduler checks synced goals once every minute and creates a `Pending` run when it finds a new goal, a changed goal definition, or an advanced base commit.
The orchestrator launches a sandbox pod in the `ao-sandboxes` namespace.
Track runs in Kubernetes with the `HeroRun` custom resource:

```bash
kubectl get hr -n ao-sandboxes -w
```

The output displays the goal name, current phase, branch name, and elapsed time.
A run moves through the `Pending`, `Preparing`, `Working`, `Selecting`, and `OpeningPR` phases before reaching a terminal phase of `Succeeded`, `NoImprovement`, `VerifyFailed`, `Failed`, `Cancelled`, or `Expired`.

Inspect run details and agent transcripts in the web UI.
Port-forward the web service to your local workstation:

```bash
kubectl -n ao-system port-forward svc/ao 8080:8080
```

Open `http://localhost:8080/` in your browser.
Sign in with an authorized GitHub account.
The web UI requires GitHub OAuth authentication and limits sign-in to users listed in `AO_GITHUB_ALLOWED_USERS`.
Local kind clusters run with `--insecure-no-auth`.
The run page displays run details, the session tree, the phase timeline of state events, and the frozen goal definition.
Verification events in the phase timeline show an expandable output tail and a **Full log** link.
The control plane saves combined verification stdout and stderr up to 10 MiB under the run state directory and serves it from that link.
Follow any session link from the run page to inspect its transcript and tool executions.

You will see several event kinds in the run event log:

- `verify_passed`: the candidate passed the verification command.
- `verify_failed`: the candidate failed the verification command or the command timed out. During `Selecting`, this ends the run in `VerifyFailed`. During `Working`, inline verification returns the error to the agent so it can fix and retry.
- `no_changes`: the agent made no git commits against the base commit.
- `refused`: the agent modified forbidden files under `.goals/`.
- `deadline_exceeded`: the run reached its `budget.maxDuration` or the `--default-max-duration` default of `1h` and the orchestrator ended it.
- `message_posted`: a user posted a message to the session associated with the run.
- `branch_pushed`: the control plane pushed the candidate branch to the forge.
- `pull_request_opened`: the control plane opened a pull request on the repository.

## The Result

When a candidate passes verification, the control plane pushes commits to a branch named `auto-optimizer/<goal>/<run-id>` on your fork.
The control plane then opens a pull request against the default branch of the fork.
The pull request originates from the configured GitHub App or the account that owns `GITHUB_TOKEN`.
The pull request description includes harness-generated run metadata and the agent-written description.
Set `AO_PR_PUBLIC_URL` in `ao-config` to include a link to the run page in the metadata.
For finite goals, the scheduler does not start another run while a pull request for that goal remains open.
Review and merge or close the pull request before running a finite goal again.
For `eternal: true` goals, the scheduler starts a replacement run after the previous run finishes even while a pull request remains open.
The scheduler still allows at most one active run per goal.
Once a run finishes, you can use the **Run again** button on the run page to start a new run when no open pull request blocks the goal.

## Limits to Know About Today

Keep current system limits in mind when running goals.

- Without a Service Portal Controller configured, sandboxes have the cluster's default network egress and hold no credentials. When `--portal-controller-addr` is configured, sandboxes are intercepted by service-portals in per-node NRI mode and bound to an egress allowlist before execution begins. Configure allowed egress with `--sandbox-egress-hosts`, which accepts bare host names (for HTTPS on port 443) or `http://name` / `http://name:port` for cleartext HTTP (such as an in-cluster git server). Each entry must be a valid DNS name pattern; IP addresses are not accepted.
- The harness records `budget.maxCostUSD` in run records, but it does not enforce monetary limits yet. Enforce bounds by setting `--max-turns` on the server and `budget.maxDuration` in each goal.
- Sandboxes default to an `emptyDir` volume for the workspace, so deleting the Sandbox removes the workspace. Set `--workspace-storage-class` or `AO_WORKSPACE_STORAGE_CLASS` to a StorageClass such as `objectfs-exclusive-local` from gke-labs/in-cluster-storage to enable persistent workspaces. Use `--workspace-size` or `AO_WORKSPACE_SIZE` to change the `10Gi` default claim size. With persistent workspaces enabled, the orchestrator provisions one PersistentVolumeClaim per goal and reuses it across runs so workspace files outside `/workspace/repo` survive sandbox deletion.
- `kube-apiserver` stores `HeroRun`, `Session`, and `SessionMessage` custom resources. Bulk state such as repository metadata, transcripts, verification logs, and event logs lives on the ReadWriteOnce PersistentVolumeClaim named `ao-state`, which is bound to one zone.
- The deployment runs exactly one replica. Shared storage such as ObjectFS (epic #33) is what allows more than one replica.

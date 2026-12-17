# 0.9.3

## Fixes

- k8s-novolume: opt-in OpenShift upload-completion accommodation — with `ACTIONS_RUNNER_EXEC_RESUME_ENABLED` set, workspace uploads that lose their exec status frame are confirmed via a sentinel marker instead of failing, without treating a bare connection close as success.

# 0.9.2

## Fixes

- k8s & k8s-novolume: propagate script-step exit codes so failed steps surface a non-zero result; reject with a typed error when an exec stream closes before a status frame arrives.
- k8s-novolume: add opt-in resumable exec recovery for dropped exec streams, enabled with `ACTIONS_RUNNER_EXEC_RESUME_ENABLED` and off by default.
- k8s-novolume: add an ownership fallback for no-volume upload extraction: chown 1001:1001 when running as root; otherwise grant group/other write, preserving `fsGroup:1001`.

- k8s-novolume: preserve supported workspace symlinks and skip pod-local or unsupported links instead of failing the copy ([#489](https://github.com/actions/runner-container-hooks/pull/489), [#496](https://github.com/actions/runner-container-hooks/pull/496), [#500](https://github.com/actions/runner-container-hooks/pull/500)).
- k8s-novolume: limit runner memory use during large workspace copies without timing out healthy connections while the copy is paused ([#490](https://github.com/actions/runner-container-hooks/pull/490)).
- k8s-novolume: clean up partially copied files after the retry wait so the next attempt starts cleanly ([#497](https://github.com/actions/runner-container-hooks/pull/497), [#499](https://github.com/actions/runner-container-hooks/pull/499)).

## Misc

- Update npm dependencies across packages ([#498](https://github.com/actions/runner-container-hooks/pull/498)).

## SHA-256 Checksums

The SHA-256 checksums for the packages included in this build are shown below. Each archive is also published with a matching `.sha256` sidecar file.

- actions-runner-hooks-docker-<HOOK_VERSION>.zip <DOCKER_SHA>
- actions-runner-hooks-k8s-<HOOK_VERSION>.zip <K8S_SHA>
- actions-runner-hooks-k8s-novolume-<HOOK_VERSION>.zip <K8S_NOVOLUME_SHA>

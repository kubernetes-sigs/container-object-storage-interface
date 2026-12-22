# Release Process

The Container Object Storage Interface (COSI) Project is released on an as-needed basis.

The process is as follows:

1. Create an issue proposing a new release
2. Two [OWNERS](OWNERS) must LGTM the release issue
3. Switch to the `release-*` branch to be released (e.g., `release-0.3`)
4. Set `VERSION` in semver form (`vX.Y.Z-extra`, e.g., `v0.3.999`)
5. Set tags `git tag -s $VERSION && git tag -s client/$VERSION && git tag -s proto/$VERSION`
6. Push tags `git push $VERSION && git push client/$VERSION && git push proto/$VERSION`
7. Draft a GitHub release for `$VERSION` (not for client or proto)
8. Wait for the prow image push job to complete:
   https://prow.k8s.io/?repo=kubernetes-sigs%2Fcontainer-object-storage-interface&job=post-container-object-storage-interface-push-images
9. For official releases, promote the image. E.g., https://github.com/kubernetes/k8s.io/pull/8549
10. Publish the GitHub release
11. Close the issue for the release

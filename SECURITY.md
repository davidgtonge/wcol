# Security

## Report a vulnerability

[Report it privately on GitHub](https://github.com/davidgtonge/wcol/security/advisories/new), not in
a public issue. Say which version you ran, and include a query and file that show the problem if
you can. Fixes go into the next release; older releases are not patched.

## Verify a download

Releases after v0.1.3 carry a signed record of the commit and workflow that built each archive.
Check an archive with the [GitHub CLI](https://cli.github.com/), before you unpack it:

```bash
gh attestation verify wcol-linux-x86_64.tar.gz \
  --repo davidgtonge/wcol \
  --signer-workflow davidgtonge/wcol/.github/workflows/release.yml
```

This shows that GitHub Actions built the file from this repository, and that it has not changed
since. It does not show that the code is free of bugs. To also require one version, add
`--source-ref refs/tags/<version>`.

v0.1.3 and earlier have only `SHA256SUMS`, which catches a damaged download but does not show who
built it.

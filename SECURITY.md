# Security

## Reporting a vulnerability

Report it privately on the repository's
[Security tab](https://github.com/contrastdata/lakeserve/security/advisories/new) (**Report a
vulnerability**), or by email to [support@contrastdb.com](mailto:support@contrastdb.com) with
"Security" in the subject. Do not open a public issue or pull request.

Include:

- the affected version (`lakeserve --version`)
- how the server is deployed: `lakeserve start`, or a coordinator with workers, and the catalog
  and storage behind it
- steps to reproduce

## Supported versions

Lakeserve is preview software. Fixes go into the next release. Earlier releases are not patched.

## Security model

- A server that listens beyond its own host requires a password. The exception is `--no-password`,
  for when a proxy or private network authenticates clients. The HTTP endpoint also refuses
  requests for unknown hosts and requests from other sites.
- A coordinator and its workers authenticate each other with a shared mesh secret. The mesh is
  not encrypted, so run it on a private network.

[Deploying](docs/deploying.md) describes both. A way past the password or the mesh secret is a
vulnerability. Reading mesh traffic on the network that carries it is not. Keep that network
private.

# Security

## Reporting

Use private vulnerability reporting in GitHub's Security tab. If private reporting is unavailable, ask the maintainer for a private channel before sharing details.

## Operational security

- Run the unauthenticated benchmark responder only on a trusted, isolated network.
- Use a private Unix socket directory and restrict `/dev/tbstream*` access to the operating account.
- Treat memory keys and endpoint handles as capabilities and share them only with trusted peers.

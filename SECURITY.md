# Security policy

## Supported versions

Only the latest release receives security fixes.

## Reporting a vulnerability

Please do not open a public issue. Use GitHub private vulnerability reporting:
<https://github.com/matsnowak/kafka-scribe/security/advisories/new>

Include the `kscribe` version, how to reproduce the problem and what you think
the impact is.

This is a single-maintainer project. I will try to acknowledge a report within
a week and to follow up with a fix or an assessment as soon as I can, but there
is no guaranteed response time.

## Scope

In scope:

- Credentials leaking through `kscribe` itself, for example into logs, error
  messages or capture files. Credentials are passed as Kafka client properties
  and should never be written out.
- Memory safety or parsing bugs triggered by a malformed capture file or by
  hostile broker data.
- Capture or replay behaviour that silently writes to or reads from a different
  location or topic than requested.

Keep in mind that capture files contain the full key, value and headers of
every recorded message and may therefore hold production or personal data.
Protecting those files (permissions, storage, retention) is the user's
responsibility.

Out of scope: vulnerabilities in Kafka brokers, in `librdkafka` or other
dependencies (report those upstream; I will update the dependency once a fix
is released) and issues that need an already compromised local machine.

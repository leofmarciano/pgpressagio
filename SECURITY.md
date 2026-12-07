# Security Policy

## Supported versions

Pressagio is pre-1.0. Security fixes are made on `main` and released for the latest minor
version only.

| Version | Supported |
|---|---|
| 0.1.x | Yes |
| older | No |

## Reporting a vulnerability

Please do not open a public issue for a security problem.

Report it privately through GitHub Security Advisories:
<https://github.com/leofmarciano/pgpressagio/security/advisories/new>
("Security" tab of the repository, "Report a vulnerability").

Include what you can of the following:

- the affected component (Gate, Edge, Relay, Node.js SDK, `install.sql`, deployment manifests)
  and the version or commit;
- the configuration needed to reproduce it;
- the steps or a proof of concept;
- the impact you expect.

You will get an acknowledgement on the advisory. Once the report is confirmed, the fix is
prepared in a private fork of the advisory, released, and the advisory is published with credit
to the reporter unless you ask otherwise.

## What counts as a vulnerability here

Besides the usual classes (memory safety, authentication or authorization bypass, injection,
denial of service by a single unauthenticated client), Pressagio treats these as security
problems:

- **A stale read.** Any way to make an Edge serve a cached result after a write in its
  footprint was acknowledged violates the central guarantee of the project. If you are unsure
  whether a stale read you observed is exploitable, report it privately anyway.
- A write to a tracked table that reaches the database without an announcement and is not
  refused by the database or detected by the tripwire.
- Reading or forging the contents of a backpack without its key.

## Out of scope

- The fault-injection variables of builds made with `--features chaos`. Those builds are for
  testing and must not run in production; production builds refuse to start when the variables
  are set.
- A PostgreSQL superuser bypassing the Gate. The control role is highly privileged by design
  (see the deployment section of the README); protecting its credentials is the operator's
  responsibility.
- The development Compose file and its fixed password, which binds to `127.0.0.1` only.

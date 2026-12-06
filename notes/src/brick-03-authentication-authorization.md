# Brick 3: Authentication and Authorization
_QueuingKong interview notes: concepts, design decisions, and questions with answers_

## 1. How to Pitch This Brick

### The 30-second version

"I secured the API gateway myself, without an auth framework, on top of standard security libraries. Users log in with a password hashed with Argon2id and get a short-lived JWT. For scripts they can create API keys, which are stored only as SHA-256 hashes, shown once, revocable, and can never exceed their owner's current permissions. The gateway is the single enforcement point. It accepts exactly one credential per request, checks a per-route role policy (for example, users can read products but only admins can change them), strips the credentials, and forwards a verified identity to the backend in headers that clients cannot spoof. I covered forged and expired tokens, alg-none, algorithm confusion, timing-based username probing, concurrent duplicate sign-ups, and a real bug where startup validation errors printed secrets into logs."

### The 2-minute version: talk in this order

1. **Problem:** every backend service shouldn't re-implement authentication. The gateway does it once.
2. **Identity:** passwords (Argon2id, off the event loop), JWTs for sessions, API keys for machines.
3. **Authorization:** roles with a hierarchy (admin implies user) and per-route policy (`public`, `roles`, `write_roles`), plus admin-only management APIs.
4. **Propagation:** credentials stop at the gateway; services get `X-User-*` headers that the gateway overwrites.
5. **Hardening details:** pinned JWT algorithm, required claims, constant-time comparisons, uniform error messages, `Cache-Control: no-store`, last-admin protection, keys can't mint keys.
6. **Bugs found by testing:** a Pydantic validation error leaked the bootstrap password into logs; HS512 accepted keys that were too short; building TLS contexts made every gateway start 0.4 s slower.

> **Interview tip:** Security answers land best as threat, then mitigation: "A leaked API key could create fresh keys and survive its own revocation, so creating keys requires an interactive login." Always name the attack you're preventing.

## 2. What Was Built

| Module | Responsibility |
|---|---|
| `models.py` | `Role`, role hierarchy, `UserRecord`, `ApiKeyRecord`, `Principal` |
| `passwords.py` | Argon2id hashing in worker threads, bounded by a `CapacityLimiter`; dummy-hash timing equalization |
| `tokens.py` | JWT issue and verify with a pinned algorithm, required claims, and `iss`/`aud` checks |
| `api_keys.py` | `qk_<id>_<secret>` generation and parsing; SHA-256 storage; constant-time comparison |
| `service.py` | `AuthService`: register, login, authenticate, keys, users, bootstrap admin |
| `dependencies.py` | `authenticate_headers()` (one parser), `get_current_principal`, `require_roles()` |
| `policy.py` | Route-level RBAC for proxied requests |
| `errors.py` | Domain errors mapped to 401/403/404/409 with `WWW-Authenticate` |
| `routes.py`, `admin_users.py` | `/auth/*` and `/admin/users` |

| Who | Can do |
|---|---|
| Anyone | `/health`, `/docs`, register (if enabled), log in |
| `user` | `/auth/me`, manage own API keys, read and write users and notifications, **read** products |
| `admin` | Everything a user can, plus **write** products, `/admin/users`, `/admin/services`, revoke anyone's key |

---

## 3. Core Concepts

### 3.1 Authentication vs authorization

**Authentication** answers "who are you?" by verifying a credential. **Authorization** answers "what may you do?" by checking that identity against a policy. They fail differently:

| Failure | Status | Meaning | Client should |
|---|---|---|---|
| No credential, or a bad, expired or revoked one | **401 Unauthorized** (misnamed; it really means unauthenticated) | "I don't know who you are" | (Re-)authenticate |
| Valid identity, insufficient permission | **403 Forbidden** | "I know who you are; the answer is no" | Not retry with the same identity |

A 401 must include a `WWW-Authenticate` header naming the scheme. RFC 6750 adds `error="invalid_token"` to tell "bad token" apart from "no token".

### 3.2 Storing passwords

- **Never store passwords, and never encrypt them.** Encryption is reversible: steal the key, and you have every password. Store a **one-way hash** instead.
- **Salt:** a random value stored with each hash, so identical passwords hash differently and precomputed (rainbow) tables are useless. Argon2 generates one per hash automatically.
- **Slow on purpose:** general-purpose hashes (SHA-256) run billions of times per second on a GPU, which makes guessing cheap. Password hashes add a tunable *cost*.
- **Argon2id** (winner of the Password Hashing Competition) is **memory-hard**: each guess needs a lot of RAM (64 MiB here), which defeats GPU and ASIC parallelism. The *id* variant combines resistance to side channels and to GPU cracking.

| Algorithm | Notes |
|---|---|
| Argon2id | OWASP's first choice; memory-hard; tunable time, memory and parallelism |
| scrypt | Memory-hard; a good alternative |
| bcrypt | Battle-tested, but not memory-hard, and **silently truncates input at 72 bytes** |
| PBKDF2 | Needs a very high iteration count; choose it when FIPS compliance requires it |

- **Pepper (optional):** a server-side secret mixed into every hash and kept outside the database, so a database dump alone isn't enough to crack hashes.
- **Upgrading parameters:** pwdlib's `verify_and_update` can re-hash with stronger parameters when a user next logs in successfully.

### 3.3 CPU-heavy work in an async server

One Argon2id hash took about **84 ms of CPU and 64 MiB of RAM** (measured).

- **Run inline in an `async def`,** it would freeze the event loop: every other request on the worker waits 84 ms per login.
- **Run in a thread** (`anyio.to_thread.run_sync`), the event loop stays free. argon2-cffi releases the GIL while hashing, so several hashes really run in parallel.
- **Bound it** with a dedicated `CapacityLimiter(4)`. Otherwise a login flood could run 40 hashes at once (the default thread pool), about 2.5 GB of RAM: a memory denial of service.
- **Verified by measurement:** `/health` answered in 3-6 ms while 8 logins were hashing at the same time.

### 3.4 Timing attacks and user enumeration

Attackers learn things from *differences*: in messages, status codes and response times.

- **Uniform messages:** "Incorrect username or password" for both unknown users and wrong passwords; "Invalid or expired credentials" for every token or key failure. The real reason goes to the server log.
- **Equal timing:** if unknown usernames returned instantly while real ones took 84 ms to hash, timing would reveal which usernames exist. Unknown users are verified against a **dummy hash** so both paths cost the same.
- **Constant-time comparison:** `==` on strings stops at the first difference, so timing leaks how many leading characters were right. `hmac.compare_digest` takes the same time either way. API keys use it, and an unknown key id is compared against a dummy hash too.
- **The honest trade-off:** registration still returns **409** for a taken username, so enumeration is possible there. Rate limiting (Brick 4) is the practical mitigation, which is what most products accept.

### 3.5 JWT anatomy and pitfalls

A JWT is `base64url(header).base64url(payload).base64url(signature)`. It is **signed, not encrypted**: anyone can read the payload, so never put secrets in it.

| Claim | Meaning | Our use |
|---|---|---|
| `sub` | Subject | User UUID |
| `iss` / `aud` | Issuer / audience | Must match exactly, or the token is rejected |
| `iat` / `nbf` / `exp` | Issued at / not before / expires | 15-minute lifetime, 5 s clock-skew leeway |
| `jti` | Unique token id | For audit logs, and for a future denylist |
| `typ` (custom) | Token type | Must be `access`, so another token type can't be substituted |

Known attacks and our defences:

- **`alg: none`:** an unsigned token that a naive library accepts. **Defence:** `algorithms=[configured]` is pinned, never read from the token header.
- **Algorithm confusion:** a server that accepts both RS256 and HS256 can be tricked into using the RSA *public* key as an HMAC secret, which lets anyone forge tokens. **Defence:** one pinned algorithm.
- **Weak keys:** HMAC keys shorter than the hash output can be brute-forced. RFC 7518 §3.2 requires at least 32/48/64 bytes for HS256/384/512, and our settings enforce exactly that (a bug we fixed this brick).
- **Missing claims:** a token without `exp` never expires. **Defence:** `options={"require": [...]}`.
- RFC 8725 ("JWT Best Current Practices") is the reference for these rules.

### 3.6 Stateless tokens and the revocation problem

A pure JWT is **stateless**: the server checks only the signature, with no lookup. That scales well, but **you can't revoke it** before `exp`.

Options, from simplest to most complete:

1. **Short lifetime** (ours: 15 minutes) limits the damage window.
2. **Per-request user lookup** (ours): the token proves identity, but roles and the enabled flag come from the *current* user record. Disabling a user or changing roles takes effect immediately. The cost is one lookup per request, which is cheap in memory and cacheable later.
3. **Denylist by `jti`** (for example in Redis, until each token's `exp`) for explicit logout.
4. **Refresh tokens:** short access tokens plus a long-lived, revocable refresh token stored server-side, so users aren't asked to log in every 15 minutes. Not built yet; a natural next step.

### 3.7 API key design

`qk_<key_id>_<secret>`

- **The prefix** `qk_` makes keys recognizable to humans and to **secret scanners** (GitHub scans for known prefixes, such as `ghp_`, in pushed code).
- **The public `key_id`** gives O(1) lookup, and is safe to log, display and use for revocation.
- **The secret** is 256 random bits from `secrets.token_urlsafe`.
- **Stored as SHA-256 only.** Argon2 protects *guessable* human passwords; a 256-bit random secret can't be guessed, so a fast hash is enough, and keeps per-request verification cheap.
- **Shown exactly once.** After creation, only its metadata can be read back.
- **Lifecycle:** optional expiry (1-365 days), revocation (idempotent), and `last_used_at` for spotting stale keys. Rotation means create new, deploy, revoke old.
- **Sent in a header, never a query string:** URLs end up in logs, browser history and `Referer` headers. (Brick 2 found httpx logging query strings at INFO.)

### 3.8 RBAC: roles, hierarchy and route policy

- **RBAC** (role-based access control): permissions attach to roles, and roles to users. Simple to audit. Alternatives: **ACLs** (permissions per object) and **ABAC** (policies over attributes, such as "the owner can edit during business hours").
- **Hierarchy:** `admin` implies `user`, so policies never list both. Roles are expanded once, when the `Principal` is built.
- **Route policy:** `public`, or authenticated plus optional `roles` (all methods) plus optional `write_roles` (POST, PUT, PATCH, DELETE only). This relies on GET, HEAD and OPTIONS being **safe** methods (RFC 9110), so services must never change state on GET.
- **Least privilege:** an API key can be limited to a subset of its owner's roles, so an admin can give CI a `user`-only key.
- **OWASP API Security Top 10:** *Broken Object Level Authorization* (API1, accessing someone else's object by id) and *Broken Function Level Authorization* (API5, calling admin functions as a user) are the two most common API flaws. Our key revocation guards the first; `require_roles` and route policies guard the second.

### 3.9 Defensive rules worth naming

- **Keys can't mint keys:** creating a key requires a JWT. Otherwise a leaked key could create a successor and outlive its own revocation.
- **Keys are bounded by their owner, live:** effective roles = expand(key roles) intersect expand(owner's *current* roles). Demoting or disabling the owner instantly narrows or kills every key they created.
- **Someone else's key gives 404, not 403,** so key ids can't be probed for existence. Admins may revoke any key.
- **The last active admin can't be demoted or disabled** (409); otherwise the system could lock itself out permanently.
- **Exactly one credential per request.** Sending both a token and a key is rejected, because they might identify different users.
- **`Cache-Control: no-store`** on responses containing tokens or keys, so no proxy or browser caches them (RFC 6749 §5.1).
- **Log injection:** user-supplied usernames are logged with `!r`, so a username containing a newline can't forge extra log lines.

### 3.10 Propagating identity to backend services

After authorizing, the gateway **removes** `Authorization` and `X-API-Key`, **removes** any client-sent `X-User-*` headers, and **adds** `X-User-Id`, `X-User-Name`, `X-User-Roles` and `X-Auth-Method`.

- **Why strip credentials:** least privilege. A compromised or logging service can't replay a user's token against other systems.
- **Why remove client-sent identity headers:** otherwise anyone could send `X-User-Roles: admin` and be believed downstream. Removing them happens even on public routes.
- **The trust assumption:** services may trust these headers *only because nothing but the gateway can reach them*. That isn't true yet (a direct call to port 8002 still works); Docker network isolation in Brick 16 makes it true.
- **Zero-trust alternatives:** forward a signed internal token (JWT) that services verify themselves (RS256 with a public key, so services can't mint tokens), or use mTLS between services (a service mesh).

### 3.11 Secrets management and a real leak

- **The signing key is required in staging and production,** and settings fail fast without it. In development a random per-process key is generated, with a warning, because tokens then die on restart and don't work across instances.
- **`SecretStr`** masks values in `repr` and logs once validation has *succeeded*.
- **The bug:** when validation *failed*, Pydantic's error message included `input_value` holding the **whole settings input**, so a misconfigured gateway printed the bootstrap password and the start of the signing key to stderr. Found during manual testing; fixed with `hide_input_in_errors=True` on the shared base settings, plus a regression test.
- **Blank values** (`GATEWAY_JWT_SECRET_KEY=` in a `.env`) count as unset, so copying `.env.example` gives a gateway that starts. A test now loads `.env.example` itself.
- **Verified:** after a full manual session, passwords, the signing key, both JWTs and the API-key secret appeared **0 times** in the logs.

### 3.12 Concurrency: hash before the uniqueness check

Registration must (1) check the username is free, (2) hash the password, (3) insert. If the `await` for hashing sits between the check and the insert, ten concurrent sign-ups for "racer" can all pass the check while each awaits its hash, and duplicates get created (a TOCTOU race). **Fix:** hash *first*, then check and insert with no `await` in between, which is atomic on the event loop. A test fires ten concurrent registrations and asserts exactly one 201 and nine 409s. With a database, the equivalent is a `UNIQUE` index plus handling the integrity error.

### 3.13 Bootstrapping the first admin

There's a chicken-and-egg problem: admin APIs need an admin, and only admins create admins. `GATEWAY_BOOTSTRAP_ADMIN_USERNAME` and `_PASSWORD` create one at startup **only if that username doesn't exist**, and never modify an existing account. Otherwise a stale environment variable could silently reset a changed password on every restart. The bootstrap password follows the same rules as any password (12+ characters, must not contain the username). Test data that broke this rule is how the inconsistency was found.

### 3.14 Testing security code

- **Negative tests outnumber positive ones:** forged signature, wrong issuer or audience, expired, alg-none, a different algorithm, a tampered payload, missing claims, a wrong token type, garbage strings, tampered and malformed keys, revoked, expired, disabled owner, demoted owner.
- **Assert what must *not* happen:** responses never echo passwords; credentials never reach the upstream; spoofed identity headers never survive; wrong password and unknown user give byte-identical responses.
- **Expiry without waiting:** issue a token with a *negative* lifetime.
- **Fast tests:** production Argon2 costs 84 ms per hash, so tests inject minimal Argon2 parameters through `build_app(password_hasher=...)`. This is an injection point, deliberately not an environment setting, so production can't be weakened by configuration.
- **Performance found by profiling:** each gateway start spent about 0.4 s building a TLS context. Sharing one per process cut the suite from 41 s to 11 s.

---

## 4. Architecture Decisions: Why A, Not B?

### Why JWTs instead of server-side sessions?

Sessions (a random id in a cookie, with state on the server) are simple and instantly revocable, but every request needs a session-store lookup, and they fit browsers better than APIs. JWTs are self-contained and verifiable by any gateway instance holding the key. **Our hybrid:** a JWT for identity, plus a cheap user lookup for current roles and status, which buys back immediate revocation. Honest point: for a single browser app, server sessions are often the better choice.

### Why HS256 instead of RS256?

The gateway is the only party that issues *and* verifies tokens, so a shared secret is enough, and HMAC is faster. RS256/EdDSA is needed when *other* parties must verify without being able to mint, for example backend services verifying forwarded tokens, or third parties using a published JWKS. It's an easy switch later, because the algorithm is configuration-driven and pinned.

### Why Argon2id instead of bcrypt?

Argon2id is memory-hard, which makes GPU and ASIC cracking far more expensive; it has independent time, memory and parallelism knobs; and it has no 72-byte input truncation. bcrypt remains acceptable and widely deployed. PBKDF2 is chosen mainly for FIPS compliance.

### Why pwdlib instead of passlib?

passlib is effectively unmaintained and breaks on current Python and bcrypt versions. pwdlib is a small, modern library from the FastAPI ecosystem that wraps argon2-cffi. We use a library for the *cryptographic primitive* (never hand-roll crypto) and implement the *auth system* ourselves.

### Why SHA-256 for API keys but Argon2 for passwords?

Slow hashes compensate for *low entropy*: humans pick guessable passwords. A 256-bit random key secret has no guessable structure, so brute-forcing it is infeasible even with a fast hash. Argon2 would add about 84 ms and 64 MiB to *every API request*. The right tool depends on the entropy of the input.

### Why use current roles from the database instead of the roles in the token?

Token roles are frozen at login. A demoted admin would keep admin rights for up to 15 minutes, and a disabled user could keep working until their token expired. Looking the user up per request makes changes immediate. Cost: one lookup per request (in memory now; cached later). This makes the token slightly less "stateless", by deliberate choice.

### Why strip the credentials instead of forwarding the Authorization header?

Least privilege, and a smaller blast radius: services don't need the raw credential, and if one logged it or was compromised, the token could be replayed elsewhere. **The alternative:** forward the token and have each service verify it (zero trust), which needs asymmetric keys and verification logic in every service. We chose a single enforcement point plus network isolation.

### Why route-level policy at the gateway instead of authorization inside each service?

Coarse-grained rules ("only admins may write products") are the same for every caller and belong at the edge, where they're enforced once and consistently. **Fine-grained, data-dependent rules** ("users may edit only their own profile") need domain data and belong in the service, which receives `X-User-Id` for exactly that. Real systems use both layers.

### Why a role hierarchy (admin implies user) instead of flat roles?

Without it, every policy must list `[user, admin]`, and forgetting one locks admins out of user features. Expanding roles once, when the principal is built, keeps policies short and correct. Flat roles plus explicit permissions (or ABAC) scale better to many roles; two roles don't need that.

### Why return 404 instead of 403 for someone else's API key?

A 403 confirms that the key id exists. A 404 for "missing" and "not yours" alike reveals nothing. GitHub uses the same pattern for private repositories.

### Why JSON login instead of the OAuth2 password form?

The OAuth2 password grant (`application/x-www-form-urlencoded`) would add a dependency (python-multipart) and the Swagger "password flow" button, but the password grant is deprecated in OAuth 2.1. JSON is simpler and consistent with the rest of the API, and Swagger's "Authorize" still works by pasting the bearer token or API key.

### Why no refresh tokens yet?

They add a second token type, server-side storage, rotation and reuse detection: real complexity that the brick didn't require. A 15-minute access token plus re-login is acceptable for an API gateway project. Refresh tokens (or a `jti` denylist for logout) are the natural next step.

### Why reject requests that carry both a token and an API key?

They could belong to two different users. Picking one silently creates confusing, exploitable behaviour. Rejecting is explicit and costs nothing.

### Why put the bootstrap admin in configuration instead of a CLI command or migration?

It works in every environment, including containers, with no extra tooling. It's idempotent (only created if missing) and validated like any password. **Downside:** the password sits in environment configuration until the admin changes it; production would inject it from a secret manager and rotate it after first login.

### Why fail startup when the signing key is missing in production, instead of generating one?

A generated key would differ per instance and per restart: tokens from instance A would fail on instance B, and every deploy would log everyone out. Failing fast surfaces the misconfiguration at deploy time instead of as confusing 401s.

### Why keep the self-registration toggle?

Open sign-up suits a public API product. Internal platforms usually want admin-provisioned accounts only. One boolean covers both, enforced in the service layer, not only the route.

---

## 5. Interview Questions and Answers

#### Fundamentals

### Q1. What's the difference between authentication and authorization?

Authentication verifies identity (a password, token or key); authorization decides whether that identity may perform an action. Failures map to 401 (unauthenticated) and 403 (forbidden).

### Q2. When do you return 401 vs 403?

401 when the request has no valid credentials, and it must include `WWW-Authenticate`. 403 when the caller is authenticated but lacks permission. Re-authenticating can fix a 401; it can't fix a 403.

### Q3. How should passwords be stored?

As salted, slow, preferably memory-hard one-way hashes: Argon2id (or scrypt or bcrypt). Never plaintext, never encrypted, never a plain fast hash like SHA-256. Each hash has a unique random salt; parameters are tuned to tens of milliseconds and can be upgraded on the next login.

### Q4. What is a salt, and what is a pepper?

A salt is random, unique per password, and stored with the hash; it defeats precomputed tables and makes identical passwords hash differently. A pepper is a single secret kept outside the database (in config or an HSM) and mixed into every hash, so a stolen database alone isn't enough to crack it.

### Q5. What's inside a JWT, and is it encrypted?

Three base64url parts: header (algorithm, type), payload (claims), signature. It's signed, not encrypted (JWE is the encrypted variant), so anyone can read the payload. It must contain nothing secret.

### Q6. Why are JWTs hard to revoke, and how do you handle it?

They're validated by signature alone, with no server state. Options: short lifetimes; a per-request lookup of the user's status and roles (what we do); a `jti` denylist until expiry; refresh tokens that can be revoked centrally.

### Q7. What is the `alg: none` attack?

A forged token whose header says `alg: none`, with no signature. A library that trusts the header accepts it as valid. The defence is to pin the accepted algorithms on the server (`algorithms=["HS256"]`).

### Q8. What is an algorithm-confusion attack?

If a server accepts both RS256 and HS256, an attacker signs a token with HS256, using the server's *public* RSA key (which is public) as the HMAC secret. A server that picks the algorithm from the token header verifies it with that same public key, and accepts the forgery. The defence is one pinned algorithm per key.

### Q9. Why use `hmac.compare_digest` instead of `==`?

`==` returns at the first mismatching character, so response time reveals how much of a guess was correct, and an attacker can recover a secret character by character. `compare_digest` takes time independent of where the strings differ.

### Q10. How should API keys be designed?

High-entropy random secrets with a recognizable prefix and a public id. Store only a hash, show the key once, send it in a header (never a URL), support expiry, revocation and rotation, track last use, and scope each key to the minimum permissions it needs.

#### Intermediate

### Q11. Walk me through a request with an API key to `POST /api/products`.

1. `ProxyRoute` matches the product route, checks the path is safe and the gateway is ready.
2. `authenticate_headers` finds exactly one credential, `X-API-Key`.
3. The key is parsed into id and secret, looked up by id, and its secret compared in constant time. The key must be active (not revoked or expired) and its owner must exist and be enabled.
4. Effective roles = expand(key roles) intersect expand(owner's current roles); `last_used_at` is updated.
5. `authorize_route`: the route is private and authenticated; POST is unsafe and `write_roles=[admin]`, so the principal needs admin, otherwise 403.
6. The proxy removes `X-API-Key` and any client-sent `X-User-*`, adds the identity headers, and forwards.

### Q12. Why does an Argon2 hash in an async endpoint hurt everyone?

The event loop is single-threaded. An 84 ms CPU-bound call inside a coroutine blocks every other request on that worker for 84 ms. Offload it to a thread (argon2-cffi releases the GIL, so hashes run in parallel), and bound the concurrency, because each hash also uses 64 MiB.

### Q13. How do you prevent username enumeration at login?

Use the same error message and status for an unknown user and a wrong password, and the same *time*: verify against a dummy hash when the user doesn't exist. Registration can still reveal taken usernames via 409; rate limiting and monitoring mitigate that.

### Q14. A user is disabled while holding a valid 15-minute token. What happens?

Their next request fails with 401. Token verification also loads the user and rejects missing or disabled accounts. Their API keys stop working too, because key authentication checks the owner.

### Q15. How do API-key roles interact with the owner's roles?

A key's roles are capped at creation (it can't request roles its owner lacks), and re-intersected with the owner's *current* roles on every request. If the owner is demoted from admin, an admin-scoped key drops to user; if nothing remains, the key stops authenticating.

### Q16. Why can't an API key create another API key?

If it could, a leaked key could mint a replacement, and revoking the leaked one wouldn't remove the attacker. Requiring a JWT (an interactive login with a password) for key creation breaks that persistence path.

### Q17. How do backend services learn who the caller is, and why can they trust it?

From `X-User-Id`, `X-User-Name`, `X-User-Roles` and `X-Auth-Method`, set by the gateway after it removes any client-supplied copies. The trust holds only if services are reachable *only* through the gateway (network isolation, Brick 16). Otherwise anyone could call a service directly with forged headers.

### Q18. What race did you guard against in registration?

A check-then-insert race: if hashing (an `await`) happened between "is the username free?" and "insert", concurrent requests could all pass the check. Hashing first, then checking and inserting with no `await` in between, makes it atomic on the event loop. A test with ten concurrent sign-ups expects one 201 and nine 409s.

### Q19. How do you bootstrap the first admin safely?

Through configuration, creating the account only if it doesn't exist, never overwriting an existing one, and applying the normal password rules. In production the password comes from a secret manager and is changed after first login. The last active admin can't be removed, which prevents lockout.

### Q20. What security headers or flags matter on auth responses?

`Cache-Control: no-store` on anything containing a token or key; `WWW-Authenticate` on 401s; tokens never set in URLs. (CORS and cookie flags such as `HttpOnly`, `Secure` and `SameSite` matter if tokens move to cookies for browsers.)

### Q21. What was the secret-leak bug?

When settings validation failed, Pydantic's error message included the raw input dictionary, including the bootstrap admin password and part of the JWT signing key, and that went to stderr and the logs. `SecretStr` only masks values after successful validation. The fix was `hide_input_in_errors=True` on the shared base settings, plus a regression test that a failing configuration's error text contains no secret.

### Q22. What was the HS512 key-length bug?

The minimum key length was a fixed 32 characters for every algorithm. RFC 7518 requires HMAC keys at least as long as the hash output: 32/48/64 bytes for HS256/384/512. PyJWT emitted an `InsecureKeyLengthWarning` in a test, which revealed it. The fix is a per-algorithm minimum, enforced at startup.

#### Advanced and system design

### Q23. How would this auth system scale across many gateway instances?

All instances share the signing key (from a secret manager), so a token from any instance is valid on all of them. Users and keys move to PostgreSQL (Brick 7) with a short-TTL cache (for example Redis) for the per-request user lookup. Denylists and rate-limit counters live in Redis. Key verification stays O(1) by key id.

### Q24. How would you add refresh tokens correctly?

Issue a short access JWT plus an opaque, random refresh token stored hashed server-side, bound to the user and device. On refresh, **rotate**: issue a new refresh token and invalidate the old one. If an old token is ever reused, treat it as theft and revoke the whole token family. Store refresh tokens in an `HttpOnly`, `Secure`, `SameSite` cookie for browsers.

### Q25. When would you switch to RS256 or EdDSA?

When verifiers shouldn't be able to mint tokens: backend services verifying forwarded tokens, multiple independent consumers, or third-party integrations. Publish the public keys as a JWKS with key ids (`kid`) so keys can be rotated without downtime.

### Q26. How do you rotate the JWT signing key without logging everyone out?

Support multiple verification keys selected by a `kid` header. Start signing with the new key while still accepting the old one for one token lifetime (15 minutes), then remove the old key.

### Q27. Where should fine-grained authorization live?

In the service that owns the data. "Users can edit only their own profile" needs the profile's owner, which the gateway doesn't know. The gateway enforces coarse role policies and passes `X-User-Id`; services enforce object-level rules. Missing object-level checks (BOLA, API1 in the OWASP API Top 10) is the most common API vulnerability.

### Q28. How would you add OAuth2/OIDC login (for example, "Sign in with Google")?

Use the authorization-code flow with PKCE: redirect to the identity provider, receive a code, exchange it server-side for an ID token, verify the ID token (signature via the provider's JWKS, `iss`, `aud`, `exp`, nonce), then map or create a local user and issue our own access token. The rest of the gateway is unchanged, because it only consumes a `Principal`.

### Q29. How do you defend login against brute force and credential stuffing?

Rate limiting per IP and per account (Brick 4), with progressive delays or temporary lockouts (careful: lockouts can be abused to deny access to legitimate users). Check passwords against breached-password lists, add MFA, monitor for failure spikes, and keep the hash slow. Uniform errors and timing deny attackers useful feedback.

### Q30. What would you change to meet stricter compliance (for example SOC 2 or PCI)?

Store secrets in a vault or KMS, rotate keys, keep audit logs of every auth event (the `reason` field and `jti` are the start of this; Brick 9), add MFA for admins, use a password policy with breached-password checks, set expiry on admin API keys, encrypt in transit everywhere (Brick 20), and use mTLS between gateway and services.

#### Scenario and debugging

### Q31. Users report being "randomly logged out" after a deploy. Why?

Most likely the signing key differs between instances or changed on deploy. For example `GATEWAY_JWT_SECRET_KEY` is unset in development mode, so each process generates its own key. Tokens signed by one instance fail on another. Check the startup warning, and give every instance the same key.

### Q32. An admin was demoted but still accesses admin APIs with an old API key. Is that possible here?

No. Effective key roles are intersected with the owner's *current* roles on every request. If it happened, the intersection or role expansion regressed, and `test_demoting_owner_narrows_their_keys` would catch it.

### Q33. A service logs `X-User-Roles: admin` for a request from a regular user. What do you check?

Whether the request came through the gateway at all: a direct call to the service bypasses header removal, which is why network isolation matters. Then check that the gateway's removal list still covers the identity headers (`test_client_cannot_spoof_identity_headers`).

### Q34. Login p99 latency spikes during a traffic burst. Why?

Argon2 work is bounded by the hashing limiter (four at a time), so a burst of logins queues behind it. That's intended: it caps CPU and memory. Options: scale the instances out, tune the Argon2 parameters within OWASP guidance, rate-limit login, and keep sessions alive (longer access tokens or refresh tokens) so users log in less often.

### Q35. A security review shows passwords in the gateway logs. Where could they come from?

Request bodies logged somewhere (we never log bodies; Brick 9 will add redaction), validation errors echoing input (fixed: our error envelope drops `input`, and settings hide input), or startup configuration errors (fixed with `hide_input_in_errors`). We verified 0 occurrences of every secret after a full manual session.

### Q36. A client sends both a valid token and a valid API key belonging to different users. What happens?

401 "Send exactly one credential". The gateway refuses to guess which identity is intended.

#### Project and behavioural

### Q37. What was the most valuable thing your tests caught?

That a failed configuration validation printed secrets. It surfaced only because a manual test used a bootstrap password containing the username, which was itself caught by a validation rule added an hour earlier. Running the real system with realistic mistakes found what unit tests didn't.

### Q38. What did you deliberately not build?

Refresh tokens, logout denylists, MFA, OAuth/OIDC, persistent storage (Brick 7), rate limiting of login (Brick 4), and network isolation (Brick 16). Each is documented as a limitation, with a clear next step.

### Q39. What are the known limitations right now?

Users and keys live in memory, per instance. Registration reveals taken usernames (409). There's no brute-force protection yet. Services can still be called directly, bypassing the gateway. There's no refresh token or logout. The bootstrap password stays in config until changed. And the Uvicorn access log still records query strings (Brick 9).

---

## 6. Quick Revision Cheat Sheet

| Topic | One-line answer |
|---|---|
| AuthN vs AuthZ | Who are you (401) vs what may you do (403) |
| `WWW-Authenticate` | Required on 401; `error="invalid_token"` for bad tokens (RFC 6750) |
| Password hash | Argon2id, salted, memory-hard; never encrypt, never use a fast hash |
| Async hashing | Worker thread (GIL released) + `CapacityLimiter`, against CPU and memory DoS |
| Enumeration | Same message and same timing (dummy hash); registration 409 is a known leak |
| Constant time | `hmac.compare_digest` for secrets |
| JWT | Signed, not encrypted; pin the algorithm; require exp/iat/nbf/sub/iss/aud/jti/typ |
| `alg: none` / confusion | Never take the algorithm from the token header |
| Key length | HMAC key >= hash size: 32/48/64 bytes for HS256/384/512 |
| Revocation | Short TTL + per-request user lookup; denylist or refresh tokens next |
| API key | `qk_<id>_<secret>`; SHA-256 stored; shown once; header only; expiry; revoke |
| Why SHA-256 for keys | 256-bit random secret: nothing to guess; slow hashes are for humans |
| Key roles | expand(key) intersect expand(owner's current roles), on every request |
| Keys minting keys | Forbidden: key creation requires a JWT |
| Others' keys | 404, not 403 (no existence leak) |
| RBAC | Roles + hierarchy (admin implies user); route `public` / `roles` / `write_roles` |
| Safe methods | GET, HEAD, OPTIONS are read-only; `write_roles` apply to the rest |
| Identity upstream | Strip credentials and spoofed `X-User-*`; add verified `X-User-*` |
| Trust boundary | Identity headers are only trustworthy with network isolation (Brick 16) |
| Bootstrap admin | Created only if missing; never overwritten; last admin protected |
| Race | Hash before check-and-insert; no `await` in the critical section |
| Config secrets | Required in prod; `SecretStr`; `hide_input_in_errors`; blank means unset |
| Responses with secrets | `Cache-Control: no-store` |

"""Access policy for proxied routes (route-level RBAC).

Each ``ServiceRoute`` declares who may call it:

* ``public=True``: anyone, even without credentials.
* otherwise the caller must be authenticated, and
  * ``roles``: if set, the caller needs at least one of them, for every method;
  * ``write_roles``: if set, the caller *also* needs one of them for unsafe
    methods (POST, PUT, PATCH, DELETE).

The default product route, for example, lets any user read the catalogue but
only admins change it.
"""

from gateway.auth.errors import MissingCredentialsError, PermissionDeniedError
from gateway.auth.models import Principal
from gateway.routing.models import ServiceRoute

# RFC 9110 "safe" methods: read-only by definition.
SAFE_METHODS = frozenset({"GET", "HEAD", "OPTIONS"})


def authorize_route(principal: Principal | None, route: ServiceRoute, method: str) -> None:
    if route.public:
        return
    if principal is None:
        raise MissingCredentialsError("Authentication required", f"anonymous request to '{route.name}'")

    if route.roles and not principal.has_any_role(frozenset(route.roles)):
        raise PermissionDeniedError(
            f"Requires role: {', '.join(sorted(route.roles))}",
            f"'{principal.username}' may not access '{route.name}'",
        )
    if method.upper() not in SAFE_METHODS and route.write_roles:
        if not principal.has_any_role(frozenset(route.write_roles)):
            raise PermissionDeniedError(
                f"Requires role for {method.upper()}: {', '.join(sorted(route.write_roles))}",
                f"'{principal.username}' may not modify '{route.name}'",
            )

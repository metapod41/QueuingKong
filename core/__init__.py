"""Shared building blocks used by every QueuingKong application.

The gateway and each backend service are independent processes, but they all
need the same plumbing: settings loading, logging, error handling, health
endpoints and a server runner. That plumbing lives here so it is written once.
"""

__version__ = "0.12.0"

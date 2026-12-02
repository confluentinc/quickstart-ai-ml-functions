"""Trust the operating system's certificates in Python (Windows, macOS and Linux).

Python's HTTPS clients (here: the Schema Registry client) check certificates against the
certifi bundle by default. On a company network that inspects HTTPS (Zscaler, Netskope),
the company's root certificate is only in the OS store, so those checks fail even though
the network works. truststore makes Python use the OS store, like git, Terraform and the
Confluent CLI already do.
"""


def use_system_certs() -> None:
    """Call once, at the start of a command, before any HTTPS connection is made."""
    try:
        import truststore

        truststore.inject_into_ssl()
    except Exception:  # missing or unsupported: fall back to Python's default certificates
        pass

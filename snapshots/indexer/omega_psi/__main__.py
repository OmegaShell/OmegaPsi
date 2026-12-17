"""Module entrypoint allowing `python -m omega_psi ...`."""

from .cli import main

if __name__ == "__main__":
    raise SystemExit(main())

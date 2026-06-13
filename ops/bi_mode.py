#!/usr/bin/env python3
"""
Modo BI do UrbanEdge.

Mantem apenas os servicos necessarios para consulta via Power BI:
MinIO + Nessie + Trino. Para os restantes containers da stack para libertar RAM.
Nao remove volumes nem apaga dados.
"""

from __future__ import annotations

import argparse
import subprocess
import sys


BI_SERVICES = {"minio", "nessie", "trino"}


def run(cmd: list[str], check: bool = True) -> subprocess.CompletedProcess[str]:
    print("+ " + " ".join(cmd))
    return subprocess.run(cmd, check=check, text=True)


def compose_services() -> set[str]:
    result = subprocess.run(
        ["docker", "compose", "config", "--services"],
        check=True,
        capture_output=True,
        text=True,
    )
    return {line.strip() for line in result.stdout.splitlines() if line.strip()}


def bi_mode() -> None:
    services = compose_services()
    keep = sorted(BI_SERVICES & services)
    stop = sorted(services - BI_SERVICES - {"minio-init"})

    if not keep:
        raise RuntimeError("Nao encontrei os servicos BI no docker-compose.")

    print("[BI Mode] A garantir servicos de leitura: " + ", ".join(keep))
    run(["docker", "compose", "up", "-d", *keep])

    if stop:
        print("[BI Mode] A parar servicos nao necessarios para Power BI.")
        run(["docker", "compose", "stop", *stop])

    print()
    print("[BI Mode] Pronto. Mantidos ativos: minio, nessie, trino.")
    print("[BI Mode] Power BI: host=10.200.1.1, port=8080, catalog=iceberg, schema=gold.")


def full_mode() -> None:
    print("[Full Mode] A arrancar stack completa.")
    run(["docker", "compose", "up", "-d"])


def status() -> None:
    run(["docker", "compose", "ps"])


def main() -> int:
    parser = argparse.ArgumentParser(description="Controla o modo leve para Power BI.")
    parser.add_argument(
        "modo",
        nargs="?",
        default="bi",
        choices=["bi", "full", "status"],
        help="bi: so MinIO+Nessie+Trino; full: stack completa; status: estado dos containers.",
    )
    args = parser.parse_args()

    try:
        if args.modo == "bi":
            bi_mode()
        elif args.modo == "full":
            full_mode()
        else:
            status()
    except subprocess.CalledProcessError as exc:
        print(f"[Erro] Comando falhou com codigo {exc.returncode}.", file=sys.stderr)
        return exc.returncode
    except Exception as exc:
        print(f"[Erro] {exc}", file=sys.stderr)
        return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())

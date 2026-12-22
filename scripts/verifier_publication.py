"""Vérifier le commit à publier et son verdict VPS avant toute création de tag."""

import json
import re
import subprocess
from pathlib import Path

SIGNATAIRES = Path(".github/aid-ci-signataires")


def git(*arguments: str) -> str:
    return subprocess.check_output(["git", *arguments], text=True).rstrip("\n")


def verifier_version(version: str) -> str:
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", version):
        raise SystemExit("Version attendue au format X.Y.Z.")
    tete = git("rev-parse", "HEAD")
    if tete != git("rev-parse", "refs/remotes/origin/main"):
        raise SystemExit("HEAD ne correspond pas à la tête de main.")

    sujet = f"chore(release): {version}"
    parents = git("show", "-s", "--format=%P", tete).split()
    candidats = [tete] + (parents if len(parents) > 1 else [])
    if not any(git("show", "-s", "--format=%s", sha) == sujet for sha in candidats):
        raise SystemExit(
            f"Sujet de release introuvable sur HEAD ou ses parents de merge : {sujet}"
        )

    tag = f"refs/tags/v{version}"
    if git("tag", "--list", f"v{version}") or git("ls-remote", "--refs", "origin", tag):
        raise SystemExit(f"Le tag v{version} existe déjà.")
    return tete


def verifier_verdict(verdict: dict, tete: str) -> None:
    if not isinstance(verdict, dict) or verdict.get("schema") != "aid-ci-verdict/2":
        raise SystemExit("Verdict aid-ci-verdict/2 requis.")
    if verdict.get("depot") != "skifer" or verdict.get("tete") != tete:
        raise SystemExit("Le verdict ne concerne pas ce dépôt et ce commit.")
    jobs = verdict.get("jobs")
    if (
        verdict.get("conclusion") != "success"
        or not isinstance(jobs, list)
        or not jobs
        or not all(
            isinstance(job, dict) and job.get("conclusion") == "success" for job in jobs
        )
        or verdict.get("revue")
        != {"chemins": [], "trop_large": False, "illisible": False}
        or verdict.get("refus", False) is not None
        or verdict.get("fusion", False) is not None
    ):
        raise SystemExit("Verdict VPS incomplet ou non vert.")


def verifier_signature(tete: str) -> None:
    if not SIGNATAIRES.is_file():
        raise SystemExit(
            f"{SIGNATAIRES} absent. La clé publique du VPS est requise pour vérifier la signature."
        )
    git("fetch", "--no-tags", "origin", f"refs/aid-ci/{tete}")
    commit = git("rev-parse", "FETCH_HEAD")
    if git("cat-file", "-t", commit) != "commit" or git(
        "show", "-s", "--format=%P", commit
    ):
        raise SystemExit("La ref du verdict doit désigner un commit sans parent.")
    verifier_verdict(json.loads(git("show", f"{commit}:verdict.json")), tete)
    entetes = git("cat-file", "commit", commit).split("\n\n", 1)[0].splitlines()
    if "gpgsig -----BEGIN SSH SIGNATURE-----" not in entetes:
        raise SystemExit("Signature SSH absente du commit du verdict.")
    git(
        "-c",
        "gpg.format=ssh",
        "-c",
        f"gpg.ssh.allowedSignersFile={SIGNATAIRES}",
        "verify-commit",
        commit,
    )


if __name__ == "__main__":
    import tomllib

    with Path("pyproject.toml").open("rb") as fichier:
        version = tomllib.load(fichier)["project"]["version"]
    verifier_signature(verifier_version(version))
    print(version)

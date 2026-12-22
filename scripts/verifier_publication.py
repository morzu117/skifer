"""Vérifier le commit à publier et son verdict VPS avant le tag ou avant publication PyPI."""

import argparse
import json
import re
import subprocess
from pathlib import Path

SIGNATAIRES = Path(".github/aid-ci-signataires")


def git(*arguments: str) -> str:
    return subprocess.check_output(["git", *arguments], text=True).rstrip("\n")


def lire_version(contenu: str) -> str:
    import tomllib

    return tomllib.loads(contenu)["project"]["version"]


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


def verifier_tag_existant(ref: str, tete: str) -> str:
    correspondance = re.fullmatch(r"refs/tags/v([0-9]+\.[0-9]+\.[0-9]+)", ref)
    if not correspondance:
        raise SystemExit("Publication attendue depuis un tag vX.Y.Z.")
    version = correspondance.group(1)
    git("fetch", "--no-tags", "origin", ref)
    commit = git("rev-parse", "--verify", "FETCH_HEAD^{commit}")
    if commit != tete:
        raise SystemExit("Le tag ne vise plus le commit demandé.")
    if git("merge-base", commit, "refs/remotes/origin/main") != commit:
        raise SystemExit("Le commit du tag ne fait pas partie de main.")
    if lire_version(git("show", f"{commit}:pyproject.toml")) != version:
        raise SystemExit("La version du tag diffère de celle de pyproject.toml.")
    return version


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
    entrees = [
        ligne.strip()
        for ligne in SIGNATAIRES.read_text(encoding="utf-8").splitlines()
        if ligne.strip() and not ligne.lstrip().startswith("#")
    ]
    if len(entrees) != 1 or not re.fullmatch(
        r'\S+[ \t]+namespaces="git"[ \t]+ssh-ed25519[ \t]+[A-Za-z0-9+/]+=*(?:[ \t]+.*)?',
        entrees[0],
    ):
        raise SystemExit('Une seule entrée namespaces="git" ssh-ed25519 est requise.')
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
        "gpg.ssh.program=/usr/bin/ssh-keygen",
        "-c",
        "gpg.program=/bin/false",
        "-c",
        "gpg.x509.program=/bin/false",
        "-c",
        f"gpg.ssh.allowedSignersFile={SIGNATAIRES}",
        "verify-commit",
        commit,
    )


def verifier_publication(tag_existant: list[str] | None = None) -> str:
    if tag_existant is None:
        version = lire_version(Path("pyproject.toml").read_text(encoding="utf-8"))
        tete = verifier_version(version)
    else:
        ref, tete = tag_existant
        version = verifier_tag_existant(ref, tete)
    verifier_signature(tete)
    return version


if __name__ == "__main__":
    analyseur = argparse.ArgumentParser(description=__doc__)
    analyseur.add_argument("--tag-existant", nargs=2, metavar=("REF", "SHA"))
    print(verifier_publication(analyseur.parse_args().tag_existant))

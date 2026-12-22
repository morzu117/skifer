"""Contrôles de publication sans accès à GitHub ni au VPS."""

import importlib.util
import json
import subprocess
from pathlib import Path

import pytest

spec = importlib.util.spec_from_file_location(
    "publication", Path(__file__).parents[1] / "scripts/verifier_publication.py"
)
publication = importlib.util.module_from_spec(spec)
spec.loader.exec_module(publication)
TETE = "a" * 40


@pytest.fixture
def verdict():
    return {
        "schema": "aid-ci-verdict/2",
        "depot": "skifer",
        "tete": TETE,
        "main": "b" * 40,
        "conclusion": "success",
        "jobs": [{"conclusion": "success"}],
        "revue": {"chemins": [], "trop_large": False, "illisible": False},
        "refus": None,
        "fusion": None,
    }


@pytest.mark.parametrize(
    "champ, valeur",
    [
        ("schema", "aid-ci-verdict/1"),
        ("depot", "autre"),
        ("tete", "b" * 40),
        ("conclusion", "action_required"),
        ("conclusion", "failure"),
        ("jobs", []),
        ("jobs", [{"conclusion": "failure"}]),
        ("revue", {"chemins": ["pytest.ini"], "trop_large": False, "illisible": False}),
        ("refus", True),
        ("fusion", True),
    ],
)
def test_verdict_refuse(verdict, champ, valeur):
    publication.verifier_verdict(verdict, TETE)
    verdict[champ] = valeur
    with pytest.raises(SystemExit):
        publication.verifier_verdict(verdict, TETE)


@pytest.mark.parametrize(
    "parents, sujet, accepte",
    [
        ("base", "chore(release): 1.2.3", True),
        ("base", "chore(release): 1.2.4", False),
        ("version", "autre", False),
        ("base version", "merge", True),
        ("base autre", "merge", False),
    ],
)
def test_sujet_et_parents(monkeypatch, parents, sujet, accepte):
    def git(*args):
        if args[0] == "rev-parse":
            return TETE
        if args[0] == "show":
            if args[2] == "--format=%P":
                return parents
            return {TETE: sujet, "version": "chore(release): 1.2.3"}.get(args[-1], "")
        return ""

    monkeypatch.setattr(publication, "git", git)
    if accepte:
        assert publication.verifier_version("1.2.3") == TETE
    else:
        with pytest.raises(SystemExit, match="Sujet"):
            publication.verifier_version("1.2.3")


@pytest.mark.parametrize("commande", ["rev-parse", "tag", "ls-remote"])
def test_refus_hors_main_ou_tag_existant(monkeypatch, commande):
    def git(*args):
        if args == ("rev-parse", "HEAD"):
            return TETE
        if args[0] == commande:
            return "autre"
        if args[0] == "rev-parse":
            return TETE
        if args[0] == "show" and args[2] == "--format=%s":
            return "chore(release): 1.2.3"
        return ""

    monkeypatch.setattr(publication, "git", git)
    with pytest.raises(SystemExit, match="main|tag"):
        publication.verifier_version("1.2.3")


def test_signataires_absents(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    with pytest.raises(SystemExit, match="clé publique du VPS"):
        publication.verifier_signature(TETE)


def test_signature_du_commit_lu(monkeypatch, tmp_path, verdict):
    signataires = tmp_path / "signataires"
    signataires.touch()
    monkeypatch.setattr(publication, "SIGNATAIRES", signataires)
    commit = "c" * 40
    reponses = {
        ("fetch", "--no-tags", "origin", f"refs/aid-ci/{TETE}"): "",
        ("rev-parse", "FETCH_HEAD"): commit,
        ("cat-file", "-t", commit): "commit",
        ("show", "-s", "--format=%P", commit): "",
        ("show", f"{commit}:verdict.json"): json.dumps(verdict),
        ("cat-file", "commit", commit): "gpgsig -----BEGIN SSH SIGNATURE-----",
    }

    def git(*args):
        if args == (
            "-c",
            "gpg.format=ssh",
            "-c",
            f"gpg.ssh.allowedSignersFile={signataires}",
            "verify-commit",
            commit,
        ):
            raise subprocess.CalledProcessError(1, args)
        return reponses[args]

    monkeypatch.setattr(publication, "git", git)
    with pytest.raises(subprocess.CalledProcessError):
        publication.verifier_signature(TETE)

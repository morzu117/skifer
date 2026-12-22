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
ENTREE = 'principal namespaces="git" ssh-ed25519 AAAA'
TAG = "refs/tags/v1.2.3"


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
    signataires.write_text(f"  # commentaire\n\n{ENTREE} commentaire\n")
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
            "gpg.ssh.program=/usr/bin/ssh-keygen",
            "-c",
            "gpg.program=/bin/false",
            "-c",
            "gpg.x509.program=/bin/false",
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


@pytest.mark.parametrize(
    "contenu",
    [
        "",
        "# commentaire",
        f"{ENTREE}\n{ENTREE}",
        "principal ssh-ed25519 AAAA",
        ENTREE.replace("git", "autre"),
        ENTREE.replace("ssh-ed25519", "ssh-rsa"),
        ENTREE.replace(" AAAA", ""),
    ],
)
def test_signataires_invalides(monkeypatch, tmp_path, contenu):
    fichier = tmp_path / "signataires"
    fichier.write_text(contenu)
    monkeypatch.setattr(publication, "SIGNATAIRES", fichier)
    with pytest.raises(SystemExit, match="ssh-ed25519"):
        publication.verifier_signature(TETE)


@pytest.fixture
def depot(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    projet = '[project]\nversion = "1.2.3"'
    Path("pyproject.toml").write_text(projet)
    reponses = {
        ("rev-parse", "HEAD"): TETE,
        ("rev-parse", "refs/remotes/origin/main"): TETE,
        ("show", "-s", "--format=%P", TETE): "base",
        ("show", "-s", "--format=%s", TETE): "chore(release): 1.2.3",
        ("tag", "--list", "v1.2.3"): "",
        ("ls-remote", "--refs", "origin", TAG): "",
        ("fetch", "--no-tags", "origin", TAG): "",
        ("rev-parse", "--verify", "FETCH_HEAD^{commit}"): TETE,
        ("merge-base", TETE, "refs/remotes/origin/main"): TETE,
        ("show", f"{TETE}:pyproject.toml"): projet,
    }

    def git(*args):
        if args not in reponses:
            raise subprocess.CalledProcessError(1, args)
        return reponses[args]

    monkeypatch.setattr(publication, "git", git)
    return reponses


@pytest.mark.parametrize("tag", [None, [TAG, TETE]])
def test_signature_obligatoire_dans_les_deux_modes(monkeypatch, depot, tag):
    pytest.importorskip("tomllib")
    if tag:
        # main a avancé depuis la création du tag.
        depot[("rev-parse", "refs/remotes/origin/main")] = "b" * 40
        Path("pyproject.toml").write_text('[project]\nversion = "1.2.4"')
    signatures = []
    monkeypatch.setattr(publication, "verifier_signature", signatures.append)
    assert publication.verifier_publication(tag) == "1.2.3"
    assert signatures == [TETE]


@pytest.mark.parametrize("ref", ["refs/heads/v1.2.3", "refs/tags/v1.2", "v1.2.3"])
def test_ref_invalide(depot, ref):
    with pytest.raises(SystemExit, match="tag"):
        publication.verifier_publication([ref, TETE])


def test_tag_absent_sur_origin(depot):
    del depot[("fetch", "--no-tags", "origin", TAG)]
    with pytest.raises(subprocess.CalledProcessError) as erreur:
        publication.verifier_publication([TAG, TETE])
    assert erreur.value.cmd[0] == "fetch"


@pytest.mark.parametrize(
    "commande, valeur, message",
    [
        (("rev-parse", "--verify", "FETCH_HEAD^{commit}"), "b" * 40, "commit demandé"),
        (("merge-base", TETE, "refs/remotes/origin/main"), "b" * 40, "main"),
        (("show", f"{TETE}:pyproject.toml"), '[project]\nversion = "1.2.4"', "version"),
    ],
)
def test_tag_refuse(depot, commande, valeur, message):
    if commande[0] == "show":
        pytest.importorskip("tomllib")
    depot[commande] = valeur
    with pytest.raises(SystemExit, match=message):
        publication.verifier_publication([TAG, TETE])

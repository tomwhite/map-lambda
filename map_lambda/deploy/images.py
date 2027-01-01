"""
Container images, for functions that need more than a binary: building them with Docker, and
keeping them in the project's repository in ECR, AWS's container registry.
"""

import base64
import shutil
import subprocess
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .aws import PROJECT_TAG, DeployError
from .spec import Function, Spec, SpecError


@dataclass(frozen=True)
class Registry:
    """The account's registry in one region, and the login that Docker pushes to it with."""

    host: str
    user: str
    password: str


def build(spec: Spec) -> dict[str, str]:
    """Each image's ID, by its function's name, built into the local Docker. Needs Docker."""
    if not spec.images:
        return {}
    if spec.workspace is None:
        raise SpecError(
            "building an image needs `workspace` set in the spec: it's built from there"
        )
    if shutil.which("docker") is None:
        raise SpecError("building an image needs Docker: https://docs.docker.com/get-docker/")
    return {function.name: _build(function, spec.workspace) for function in spec.images}


def _build(function: Function, workspace: Path) -> str:
    platform = {"x86_64": "linux/amd64", "arm64": "linux/arm64"}[function.architecture]
    with tempfile.TemporaryDirectory(prefix="map-lambda-") as directory:
        image_id = Path(directory) / "id"
        command = ["docker", "build", "--platform", platform, "--iidfile", str(image_id)]
        # Lambda refuses an image with the attestations Docker otherwise adds.
        command += ["--provenance=false", "--file", str(function.dockerfile), str(workspace)]
        if subprocess.run(command).returncode != 0:
            raise DeployError(f"building {function.name}'s image failed: see Docker's output above")
        return image_id.read_text().strip()


def repository(project: str) -> str:
    """One for each project, so that deleting a project can delete it whole."""
    return f"map-lambda-deploy/{project}"


def uri(registry: Registry, project: str, name: str, image_id: str) -> str:
    """
    Where a function's image is pushed. Its tag has the image's ID, which is a hash of its
    contents, so an unchanged image keeps its URI and CloudFormation leaves its function alone.
    """
    tag = f"{name}-{image_id.removeprefix('sha256:')[:16]}"
    return f"{registry.host}/{repository(project)}:{tag}"


def registry(ecr: Any) -> Registry:
    (login,) = ecr.get_authorization_token()["authorizationData"]
    user, _, password = base64.b64decode(login["authorizationToken"]).decode().partition(":")
    return Registry(login["proxyEndpoint"].removeprefix("https://"), user, password)


def tags(ecr: Any, project: str) -> list[str] | None:
    """The tags of the project's images, or None if it has no repository."""
    pages = ecr.get_paginator("list_images").paginate(
        repositoryName=repository(project), filter={"tagStatus": "TAGGED"}
    )
    try:
        return sorted(image["imageTag"] for page in pages for image in page["imageIds"])
    except ecr.exceptions.RepositoryNotFoundException:
        return None


def create_repository(ecr: Any, project: str) -> None:
    ecr.create_repository(
        repositoryName=repository(project), tags=[{"Key": PROJECT_TAG, "Value": project}]
    )


def delete_repository(ecr: Any, project: str) -> None:
    """Delete the project's repository, and the images in it."""
    ecr.delete_repository(repositoryName=repository(project), force=True)


def push(registry: Registry, image_id: str, uri: str) -> None:
    login = ["login", "--username", registry.user, "--password-stdin", registry.host]
    _docker(login, stdin=registry.password)
    _docker(["tag", image_id, uri])
    _docker(["push", "--quiet", uri])


def _docker(args: list[str], stdin: str = "") -> None:
    done = subprocess.run(["docker", *args], input=stdin, capture_output=True, text=True)
    if done.returncode != 0:
        raise DeployError(f"docker {args[0]} failed: {done.stderr.strip()}")

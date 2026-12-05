"""Every image a rendered manifest pulls by a fixed name comes from quay.io/simplyblock-io.

An air-gapped installation mirrors that one registry namespace. An image named
anywhere else (Docker Hub, public ECR, ghcr.io) is one the mirror does not hold,
and the node job or pod that uses it stays in ImagePullBackOff.
"""

import re
from pathlib import Path

import pytest

from simplyblock_core import constants

REGISTRY = "quay.io/simplyblock-io/"
TEMPLATES = Path(__file__).resolve().parents[2] / "simplyblock_web" / "templates"
IMAGE_LINE = re.compile(r"^\s*(?:-\s*)?image:\s*[\"']?(?P<image>[^\"'\s#]+)", re.MULTILINE)


def _fixed_images():
    for template in sorted(TEMPLATES.glob("*.j2")):
        for match in IMAGE_LINE.finditer(template.read_text(encoding="utf-8")):
            image = match.group("image")
            # A templated reference is filled in by the caller, from the
            # configured release images, and is covered by their own defaults.
            if "{{" not in image:
                yield pytest.param(image, id=f"{template.name}:{image}")


def test_the_templates_name_fixed_images():
    assert list(_fixed_images()), "no fixed image found: the pattern no longer matches the templates"


@pytest.mark.parametrize("image", _fixed_images())
def test_a_fixed_template_image_comes_from_the_simplyblock_registry(image):
    assert image.startswith(REGISTRY), f"{image} is not under {REGISTRY}"


def test_the_default_talosctl_image_comes_from_the_simplyblock_registry():
    assert constants.TALOSCTL_IMAGE.startswith(REGISTRY)

#!/usr/bin/env python3
# Copyright 2026 Supabase, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Tests for the workflows that put images into Amazon ECR.

These are mirror-image-to-ecr.yml, which copies the image of a main build, and
branch-images.yml, which builds and pushes the images of a branch. The tests
run the shell blocks of the workflow files with stand-ins for crane and aws, so
no registry or AWS account is used. They also check the trust boundary of the
jobs.
"""

import json
import os
import re
import subprocess
import tarfile
import tempfile
import unittest
from dataclasses import dataclass, field
from pathlib import Path
from typing import ClassVar

ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = ROOT / ".github" / "workflows"
MIRROR = (WORKFLOWS / "mirror-image-to-ecr.yml").read_text()
BRANCH = (WORKFLOWS / "branch-images.yml").read_text()

DIGEST = "sha256:" + "a" * 64
OTHER_DIGEST = "sha256:" + "b" * 64
SHA = "1" * 40
IMAGE = "111111111111.dkr.ecr.us-east-1.amazonaws.com/multigres"
ROLE = "arn:aws:iam::111111111111:role/push-role"

CRANE_STUB = """#!/usr/bin/env bash
echo "crane $*" >> "$STUB_DIR/calls"
key() { echo "$1" | tr '/:@' '___'; }
case "$1" in
  auth) cat > "$STUB_DIR/login-stdin" ;;
  digest)
    f="$STUB_DIR/registry/$(key "$2")"
    if [ -f "$f" ]; then cat "$f"; else echo "MANIFEST_UNKNOWN: $2" >&2; exit 1; fi ;;
  copy)
    digest="${2##*@}"
    if [ -n "${STUB_COPY_DIGEST:-}" ]; then digest="$STUB_COPY_DIGEST"; fi
    echo "$digest" > "$STUB_DIR/registry/$(key "$3")" ;;
  push)
    digest=$(jq -er '.manifests[0].digest' "$2/index.json")
    if [ -n "${STUB_PUSH_DIGEST:-}" ]; then digest="$STUB_PUSH_DIGEST"; fi
    echo "$digest" > "$STUB_DIR/registry/$(key "$3")" ;;
esac
"""

AWS_STUB = """#!/usr/bin/env bash
echo "aws $*" >> "$STUB_DIR/calls"
tag=""
for a in "$@"; do
  case "$a" in imageTag=*) tag="${a#imageTag=}" ;; esac
done
if [ -n "${STUB_ECR_ERROR:-}" ]; then echo "$STUB_ECR_ERROR" >&2; exit 254; fi
if [ -f "$STUB_DIR/ecr/$tag" ]; then cat "$STUB_DIR/ecr/$tag"; exit 0; fi
echo "An error occurred (ImageNotFoundException) when calling DescribeImages" >&2
exit 254
"""


@dataclass
class Outcome:
    """The result of a script, with the files that it wrote."""

    returncode: int
    stdout: str
    stderr: str
    summary: str = ""
    outputs: dict = field(default_factory=dict)


def run_block(text: str, job: str, step: str) -> str:
    """Return the run script of a step, without the YAML indentation."""
    body = text.split(f"\n  {job}:\n", 1)[1]
    body = re.split(r"\n  (?:[a-z][a-z0-9-]*:\n|#)", body, maxsplit=1)[0]
    step_text = body.split(f"      - name: {step}\n", 1)[1]
    step_text = step_text.split("\n      - ", 1)[0]
    script = step_text.split("        run: |\n", 1)[1]
    return "\n".join(line[10:] for line in script.split("\n"))


def job_text(text: str, job: str) -> str:
    """Return the text of one job of a workflow file."""
    body = text.split(f"\n  {job}:\n", 1)[1]
    return re.split(r"\n  (?:[a-z][a-z0-9-]*:\n|#)", body, maxsplit=1)[0]


def bash(script: str, env: dict) -> Outcome:
    # The shell can reorder PATH at start-up, so the script puts the stubs first.
    """Run a script with bash and return its outcome."""
    prelude = 'export PATH="$STUB_BIN:$PATH"\n'
    done = subprocess.run(
        ["bash", "-c", prelude + script],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    return Outcome(done.returncode, done.stdout, done.stderr)


class Fixture:
    """Stand-ins for crane and aws, with the state of two registries in files."""

    def __init__(self, testcase: unittest.TestCase):
        """Create the stand-ins in a temporary directory."""
        self.tmp = tempfile.TemporaryDirectory()
        testcase.addCleanup(self.tmp.cleanup)
        self.dir = Path(self.tmp.name)
        (self.dir / "bin").mkdir()
        (self.dir / "registry").mkdir()
        (self.dir / "ecr").mkdir()
        for name, body in (("crane", CRANE_STUB), ("aws", AWS_STUB)):
            path = self.dir / "bin" / name
            path.write_text(body)
            path.chmod(0o755)

    @staticmethod
    def _key(ref: str) -> str:
        """Turn a reference into the name of a state file."""
        return re.sub(r"[/:@]", "_", ref)

    def set_registry(self, ref: str, digest: str) -> None:
        """Record the digest that a registry holds for a reference."""
        (self.dir / "registry" / self._key(ref)).write_text(digest)

    def registry(self, ref: str):
        """Return the digest that a registry holds for a reference, if any."""
        path = self.dir / "registry" / self._key(ref)
        return path.read_text().strip() if path.exists() else None

    def set_ecr(self, tag: str, digest: str) -> None:
        """Record the digest that ECR holds for a tag."""
        (self.dir / "ecr" / tag).write_text(digest)

    def calls(self) -> str:
        """Return the commands that the stand-ins received."""
        path = self.dir / "calls"
        return path.read_text() if path.exists() else ""

    def mirror(self, **extra) -> Outcome:
        """Run the step of the mirror workflow that copies the image."""
        summary = self.dir / "summary"
        env = {
            "PATH": os.environ["PATH"],
            "STUB_BIN": str(self.dir / "bin"),
            "STUB_DIR": str(self.dir),
            "RUNNER_TEMP": str(self.dir),
            "GITHUB_STEP_SUMMARY": str(summary),
            "OWNER": "Example-Org",
            "NAME": "multigres",
            "SRC_DIGEST": DIGEST,
            "SHA": SHA,
            "IMAGE": IMAGE,
            "GH_ACTOR": "actor",
            "GH_TOKEN": "token-value",
        }
        env.update(extra)
        result = bash(run_block(MIRROR, "mirror", "Mirror the image"), env)
        result.summary = summary.read_text() if summary.exists() else ""
        return result

    def archive(self, manifests=1) -> Path:
        """An OCI image layout archive with the given number of index entries."""
        path = self.dir / "image.tar"
        index = {
            "schemaVersion": 2,
            "manifests": [
                {"digest": DIGEST if i == 0 else OTHER_DIGEST} for i in range(manifests)
            ],
        }
        source = self.dir / "layout-source"
        source.mkdir(exist_ok=True)
        (source / "index.json").write_text(json.dumps(index))
        with tarfile.open(path, "w") as tar:
            tar.add(source / "index.json", arcname="index.json")
        return path

    def push(self, archive: Path, **extra) -> Outcome:
        """Run the step of the branch workflow that pushes the image."""
        summary = self.dir / "summary"
        env = {
            "PATH": os.environ["PATH"],
            "STUB_BIN": str(self.dir / "bin"),
            "STUB_DIR": str(self.dir),
            "RUNNER_TEMP": str(self.dir),
            "GITHUB_STEP_SUMMARY": str(summary),
            "ARCHIVE": str(archive),
            "SHA": SHA,
            "BRANCH": "feature/x",
            "IMAGE": IMAGE,
        }
        env.update(extra)
        result = bash(run_block(BRANCH, "branch-push", "Push the image"), env)
        result.summary = summary.read_text() if summary.exists() else ""
        return result


class MirrorStepTest(unittest.TestCase):
    """Tests for the step of the mirror workflow that copies an image."""

    source = f"ghcr.io/example-org/multigres@{DIGEST}"

    def test_new_image_is_copied_by_digest_and_verified(self):
        """New image is copied by digest and verified."""
        f = Fixture(self)
        f.set_registry(self.source, DIGEST)
        result = f.mirror()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(f"crane copy {self.source} {IMAGE}:{SHA}", f.calls())
        self.assertEqual(f.registry(f"{IMAGE}:{SHA}"), DIGEST)
        self.assertIn(f"{IMAGE}:{SHA}@{DIGEST}", result.summary)
        # The token goes to crane on stdin and never in an argument.
        self.assertEqual((f.dir / "login-stdin").read_text(), "token-value")
        self.assertNotIn("token-value", f.calls())

    def test_ecr_repository_name_has_no_registry_host(self):
        """Ecr repository name has no registry host."""
        f = Fixture(self)
        f.set_registry(self.source, DIGEST)
        self.assertEqual(f.mirror().returncode, 0)
        self.assertRegex(
            f.calls(),
            r"aws ecr describe-images --repository-name multigres "
            r"--image-ids imageTag=1{40}",
        )

    def test_same_digest_is_skipped_without_a_copy(self):
        """Same digest is skipped without a copy."""
        f = Fixture(self)
        f.set_registry(self.source, DIGEST)
        f.set_ecr(SHA, DIGEST)
        result = f.mirror()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("skipping the copy", result.stdout)
        self.assertNotIn("crane copy", f.calls())

    def test_other_digest_fails_without_overwriting(self):
        """Other digest fails without overwriting."""
        f = Fixture(self)
        f.set_registry(self.source, DIGEST)
        f.set_ecr(SHA, OTHER_DIGEST)
        result = f.mirror()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(f"exists with digest {OTHER_DIGEST}", result.stdout)
        self.assertNotIn("crane copy", f.calls())

    def test_other_ecr_errors_fail_without_a_copy(self):
        """Other ecr errors fail without a copy."""
        for error in (
            "An error occurred (AccessDeniedException)",
            "connection refused",
            "Unable to locate credentials",
        ):
            with self.subTest(error=error):
                f = Fixture(self)
                f.set_registry(self.source, DIGEST)
                result = f.mirror(STUB_ECR_ERROR=error)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(error, result.stderr)
                self.assertNotIn("crane copy", f.calls())

    def test_missing_source_fails_before_any_ecr_call(self):
        """Missing source fails before any ecr call."""
        f = Fixture(self)
        result = f.mirror()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("was not found", result.stdout)
        self.assertNotIn("aws ", f.calls())

    def test_source_that_answers_with_another_digest_fails(self):
        """Source that answers with another digest fails."""
        f = Fixture(self)
        f.set_registry(self.source, OTHER_DIGEST)
        result = f.mirror()
        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn("aws ", f.calls())

    def test_copy_that_ends_with_another_digest_fails(self):
        """Copy that ends with another digest fails."""
        f = Fixture(self)
        f.set_registry(self.source, DIGEST)
        result = f.mirror(STUB_COPY_DIGEST="sha256:" + "c" * 64)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Digest mismatch", result.stdout)
        self.assertEqual(result.summary, "")


class PlanStepTest(unittest.TestCase):
    """Tests for the planning step of the mirror workflow."""

    def plan(self, targets: str, image: str = "multigres", digest: str = DIGEST):
        """Run the planning step with a list of targets."""
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "output"
            output.write_text("")
            result = bash(
                run_block(MIRROR, "plan", "Validate the targets"),
                {
                    "PATH": os.environ["PATH"],
                    "STUB_BIN": tmp,
                    "TARGETS": targets,
                    "IMAGE": image,
                    "DIGEST": digest,
                    "GITHUB_OUTPUT": str(output),
                },
            )
            outputs = dict(
                line.split("=", 1) for line in output.read_text().splitlines() if line
            )
        result.outputs = outputs
        return result

    @staticmethod
    def target(source="multigres", account="111111111111", **extra):
        """Return one valid target, with the given changes."""
        item = {
            "source": source,
            "image": f"{account}.dkr.ecr.us-east-1.amazonaws.com/{source}",
            "role": f"arn:aws:iam::{account}:role/push-role",
        }
        item.update(extra)
        return item

    def test_only_targets_of_the_image_are_selected(self):
        """Only targets of the image are selected."""
        targets = [
            self.target("multigres"),
            self.target("pgctld"),
            self.target("multigres", "222222222222", environment="release"),
        ]
        result = self.plan(json.dumps(targets))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.outputs["has-targets"], "true")
        selected = json.loads(result.outputs["targets"])
        self.assertEqual([t["source"] for t in selected], ["multigres", "multigres"])
        self.assertEqual(
            selected[0],
            {
                "source": "multigres",
                "name": "multigres in 111111111111",
                "image": IMAGE,
                "role": ROLE,
                "region": "us-east-1",
                "environment": "",
            },
        )
        self.assertEqual(selected[1]["environment"], "release")

    def test_region_comes_from_the_image_host(self):
        """Region comes from the image host."""
        item = self.target()
        item["image"] = "111111111111.dkr.ecr.ap-southeast-2.amazonaws.com/multigres"
        result = self.plan(json.dumps([item]))
        selected = json.loads(result.outputs["targets"])
        self.assertEqual(selected[0]["region"], "ap-southeast-2")

    def test_no_target_for_the_image_is_not_an_error(self):
        """No target for the image is not an error."""
        result = self.plan(json.dumps([self.target("pgctld")]))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.outputs["has-targets"], "false")
        self.assertEqual(result.outputs["targets"], "[]")

    def test_invalid_lists_are_rejected(self):
        """Invalid lists are rejected."""
        good = self.target()
        for bad in (
            "",
            "not json",
            "{}",
            "[]",
            "[1]",
            "[{}]",
            json.dumps([{**good, "source": 1}]),
            json.dumps([{**good, "source": "Bad Name"}]),
            json.dumps([{**good, "image": "ghcr.io/example/multigres"}]),
            json.dumps([{**good, "image": IMAGE + ":tag"}]),
            json.dumps([{**good, "image": IMAGE + ";id"}]),
            json.dumps([{**good, "role": "arn:aws:iam::111111111111:user/x"}]),
            json.dumps([{**good, "role": "role"}]),
            json.dumps([{**good, "name": "a\nb"}]),
            json.dumps([{**good, "name": "$(id)"}]),
            json.dumps([{**good, "environment": "a b"}]),
            json.dumps([{**good, "environment": 1}]),
            json.dumps([good, good]),
        ):
            with self.subTest(bad=bad):
                result = self.plan(bad)
                self.assertNotEqual(result.returncode, 0)
                self.assertNotIn("targets", result.outputs)

    def test_invalid_image_names_and_digests_are_rejected(self):
        """Invalid image names and digests are rejected."""
        targets = json.dumps([self.target()])
        for image in ("", "Multigres", "a b", "a;b", "$(id)"):
            with self.subTest(image=image):
                self.assertNotEqual(self.plan(targets, image=image).returncode, 0)
        for digest in ("", "latest", "sha256:abc", DIGEST + "0", "sha1:" + "a" * 40):
            with self.subTest(digest=digest):
                self.assertNotEqual(self.plan(targets, digest=digest).returncode, 0)


class TrustBoundaryTest(unittest.TestCase):
    """Tests for the trust boundary of the mirror workflow and its callers."""

    callers: ClassVar[dict[str, tuple[str, str]]] = {
        "docker-build.yml": ("docker", "multigres"),
        "docker-build-pgctld.yml": ("docker-pgctld", "pgctld"),
        "docker-build-multiadmin-web.yml": ("docker-multiadmin-web", "multiadmin-web"),
    }

    def test_mirror_jobs_stay_off_by_default_and_have_narrow_permissions(self):
        """Mirror jobs stay off by default and have narrow permissions."""
        plan = job_text(MIRROR, "plan")
        mirror = job_text(MIRROR, "mirror")
        self.assertIn("if: vars.IMAGE_MIRROR_TARGETS != ''", plan)
        self.assertIn("permissions: {}", plan)
        self.assertIn("if: needs.plan.outputs.has-targets == 'true'", mirror)
        # Only the job that holds the AWS role can request an OIDC token.
        self.assertIn(
            "    permissions:\n      packages: read\n      id-token: write\n",
            mirror,
        )
        self.assertEqual(MIRROR.count("id-token: write"), 1)
        self.assertNotIn("actions/checkout", MIRROR)
        self.assertNotIn("secrets.", MIRROR)
        self.assertIn("permissions: {}\n\njobs:", MIRROR)

    def test_values_reach_scripts_only_through_env(self):
        """Values reach scripts only through env."""
        for job, step in (
            ("plan", "Validate the targets"),
            ("mirror", "Install crane"),
            ("mirror", "Mirror the image"),
        ):
            with self.subTest(step=step):
                self.assertNotIn("${{", run_block(MIRROR, job, step))

    def test_build_workflows_mirror_only_main_and_only_when_asked(self):
        """Build workflows mirror only main and only when asked."""
        for name, (job, image) in self.callers.items():
            with self.subTest(workflow=name):
                text = (WORKFLOWS / name).read_text()
                self.assertIn(
                    "outputs:\n      digest: ${{ steps.build.outputs.digest }}",
                    job_text(text, job),
                )
                caller = job_text(text, "mirror")
                self.assertIn(f"needs: {job}", caller)
                self.assertIn(
                    "if: vars.IMAGE_MIRROR_TARGETS != '' && "
                    "github.ref == 'refs/heads/main'",
                    caller,
                )
                self.assertIn(
                    "permissions:\n      packages: read\n      id-token: write\n",
                    caller,
                )
                self.assertIn(
                    "uses: ./.github/workflows/mirror-image-to-ecr.yml", caller
                )
                self.assertIn(f"image: {image}", caller)
                self.assertIn(f"digest: ${{{{ needs.{job}.outputs.digest }}}}", caller)
                # Only the mirror job can request an OIDC token in these workflows.
                self.assertEqual(text.count("id-token: write"), 1)


class BranchPlanTest(unittest.TestCase):
    """Tests for the planning step of the branch workflow."""

    def plan(self, targets: str) -> Outcome:
        """Run the planning step with a list of targets."""
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "output"
            output.write_text("")
            result = bash(
                run_block(BRANCH, "branch-plan", "Validate the targets"),
                {
                    "PATH": os.environ["PATH"],
                    "STUB_BIN": tmp,
                    "TARGETS": targets,
                    "GITHUB_OUTPUT": str(output),
                },
            )
            result.outputs = dict(
                line.split("=", 1) for line in output.read_text().splitlines() if line
            )
        return result

    @staticmethod
    def target(source="multigres", account="111111111111", **extra):
        """Return one valid target, with the given changes."""
        item = {
            "source": source,
            "image": f"{account}.dkr.ecr.us-east-1.amazonaws.com/{source}",
            "role": f"arn:aws:iam::{account}:role/push-role",
        }
        item.update(extra)
        return item

    def test_builds_and_pushes_are_planned_from_the_sources(self):
        """Builds and pushes are planned from the sources."""
        targets = [
            self.target("multigres"),
            self.target("multigres", "222222222222", environment="dev"),
            self.target("multiadmin-web"),
        ]
        result = self.plan(json.dumps(targets))
        self.assertEqual(result.returncode, 0, result.stderr)
        builds = json.loads(result.outputs["builds"])
        pushes = json.loads(result.outputs["pushes"])
        # One build for each source, however many targets it has.
        self.assertEqual(
            builds,
            [
                {
                    "image": "multiadmin-web",
                    "context": "web/multiadmin/",
                    "file": "web/multiadmin/Dockerfile",
                },
                {"image": "multigres", "context": ".", "file": "./Dockerfile"},
            ],
        )
        self.assertEqual(len(pushes), 3)
        self.assertEqual(
            pushes[0],
            {
                "source": "multigres",
                "name": "multigres in 111111111111",
                "image": IMAGE,
                "role": ROLE,
                "region": "us-east-1",
                "environment": "",
            },
        )
        self.assertEqual(pushes[1]["environment"], "dev")

    def test_pgctld_has_its_own_dockerfile(self):
        """Pgctld has its own dockerfile."""
        result = self.plan(json.dumps([self.target("pgctld")]))
        builds = json.loads(result.outputs["builds"])
        self.assertEqual(builds[0]["file"], "./Dockerfile.pgctld")

    def test_invalid_lists_are_rejected(self):
        """Invalid lists are rejected."""
        good = self.target()
        for bad in (
            "",
            "not json",
            "{}",
            "[]",
            "[{}]",
            json.dumps([{**good, "source": "other"}]),
            json.dumps([{**good, "source": "../Dockerfile"}]),
            json.dumps([{**good, "source": 1}]),
            json.dumps([{**good, "image": "ghcr.io/example/multigres"}]),
            json.dumps([{**good, "image": IMAGE + ":tag"}]),
            json.dumps([{**good, "role": "arn:aws:iam::111111111111:user/x"}]),
            json.dumps([{**good, "name": "$(id)"}]),
            json.dumps([{**good, "environment": "a b"}]),
            json.dumps([good, good]),
        ):
            with self.subTest(bad=bad):
                result = self.plan(bad)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(result.outputs, {})


class BranchPushTest(unittest.TestCase):
    """Tests for the step of the branch workflow that pushes an image."""

    def test_new_image_is_pushed_from_the_layout_and_verified(self):
        """New image is pushed from the layout and verified."""
        f = Fixture(self)
        result = f.push(f.archive())
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertRegex(f.calls(), rf"crane push \S+/oci-layout {IMAGE}:{SHA}")
        self.assertEqual(f.registry(f"{IMAGE}:{SHA}"), DIGEST)
        self.assertIn(f"{IMAGE}:{SHA}@{DIGEST}", result.summary)
        self.assertIn("feature/x", result.summary)

    def test_same_digest_is_skipped_without_a_push(self):
        """Same digest is skipped without a push."""
        f = Fixture(self)
        f.set_ecr(SHA, DIGEST)
        result = f.push(f.archive())
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("skipping the push", result.stdout)
        self.assertNotIn("crane push", f.calls())

    def test_other_digest_keeps_the_existing_image_with_a_warning(self):
        """Other digest keeps the existing image with a warning."""
        f = Fixture(self)
        f.set_ecr(SHA, OTHER_DIGEST)
        result = f.push(f.archive())
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("::warning::", result.stdout)
        self.assertNotIn("crane push", f.calls())

    def test_other_ecr_errors_fail_without_a_push(self):
        """Other ecr errors fail without a push."""
        for error in ("An error occurred (AccessDeniedException)", "no credentials"):
            with self.subTest(error=error):
                f = Fixture(self)
                result = f.push(f.archive(), STUB_ECR_ERROR=error)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(error, result.stderr)
                self.assertNotIn("crane push", f.calls())

    def test_archive_without_exactly_one_index_fails(self):
        """Archive without exactly one index fails."""
        f = Fixture(self)
        result = f.push(f.archive(manifests=2))
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("exactly one image index", result.stdout)
        self.assertNotIn("aws ", f.calls())

    def test_push_that_ends_with_another_digest_fails(self):
        """Push that ends with another digest fails."""
        f = Fixture(self)
        result = f.push(f.archive(), STUB_PUSH_DIGEST="sha256:" + "c" * 64)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Digest mismatch", result.stdout)
        self.assertEqual(result.summary, "")


class BranchTrustBoundaryTest(unittest.TestCase):
    """Tests for the trust boundary of the branch workflow."""

    def test_workflow_runs_for_branches_and_is_off_by_default(self):
        """Workflow runs for branches and is off by default."""
        trigger = BRANCH.split("\non:\n", 1)[1].split("\npermissions:", 1)[0]
        self.assertIn("branches-ignore:\n      - main", trigger)
        self.assertNotIn("pull_request", trigger)
        self.assertIn("permissions: {}\n\nconcurrency:", BRANCH)
        plan = job_text(BRANCH, "branch-plan")
        self.assertIn("if: vars.BRANCH_IMAGE_TARGETS != ''", plan)
        self.assertIn("permissions: {}", plan)

    def test_build_job_has_no_credentials(self):
        """Build job has no credentials."""
        build = job_text(BRANCH, "branch-build")
        self.assertIn("    permissions:\n      contents: read\n    strategy:", build)
        self.assertNotIn("id-token", build)
        self.assertNotIn("secrets.", build)
        self.assertNotIn("aws-actions", build)
        self.assertNotIn("push: true", build)
        self.assertIn("outputs: type=oci,dest=image.tar", build)

    def test_push_job_holds_the_role_and_nothing_else(self):
        """Push job holds the role and nothing else."""
        push = job_text(BRANCH, "branch-push")
        self.assertIn("    permissions:\n      id-token: write\n    strategy:", push)
        self.assertNotIn("actions/checkout", push)
        self.assertNotIn("secrets.", push)
        self.assertEqual(BRANCH.count("id-token: write"), 1)

    def test_values_reach_scripts_only_through_env(self):
        """Values reach scripts only through env."""
        for job, step in (
            ("branch-plan", "Validate the targets"),
            ("branch-push", "Install crane"),
            ("branch-push", "Push the image"),
        ):
            with self.subTest(step=step):
                self.assertNotIn("${{", run_block(BRANCH, job, step))


if __name__ == "__main__":
    unittest.main()

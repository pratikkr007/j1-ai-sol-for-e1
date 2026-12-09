"""Local Git branch preparer used by the sequential E1 scheduler."""
from pathlib import Path
import subprocess


class GitBranchPreparer:
    """Create/switch to each task branch from its configured base branch.

    This operates on a local Git checkout. It does not push branches to a remote.
    Existing task branches are reused rather than reset, preserving agent work.
    """

    def __init__(self, repository):
        self.repository = str(Path(repository).resolve())
        self._git("rev-parse", "--git-dir")

    def _git(self, *args):
        return subprocess.run(
            ["git", "-C", self.repository, *args],
            check=True, text=True, capture_output=True
        ).stdout.strip()

    def __call__(self, task):
        branch = task.branch
        base = task.base_branch
        if base == "__MULTIPLE_PARENTS__":
            raise ValueError(
                f"Task {task.id} has multiple prerequisites; create an integration branch first"
            )
        self._git("check-ref-format", "--branch", branch)
        base_commit = self._git("rev-parse", "--verify", f"{base}^{{commit}}")
        exists = subprocess.run(
            ["git", "-C", self.repository, "show-ref", "--verify", "--quiet",
             f"refs/heads/{branch}"], check=False
        ).returncode == 0
        if not exists:
            self._git("branch", "--no-track", branch, base_commit)
        self._git("switch", branch)
        return {"branch": branch, "base_commit": base_commit,
                "worktree": self.repository}

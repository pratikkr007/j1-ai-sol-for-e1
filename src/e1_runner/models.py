from dataclasses import dataclass
from enum import Enum

class TaskStatus(str, Enum):
    BLOCKED="blocked"; READY="ready"; RUNNING="running"
    PR_OPEN="pr_open"; MERGED="merged"; ACCEPTED="accepted"
    FAILED="failed"; ABANDONED="abandoned"

class CompletionPolicy(str, Enum):
    PR_GREEN="pr_green"; MERGED="merged"; ACCEPTED="accepted"

@dataclass(frozen=True)
class Task:
    id: str
    title: str
    branch: str
    base_branch: str
    status: TaskStatus
    completion_policy: CompletionPolicy
    attempt: int
    lease_owner: str | None
    lease_until: float | None
    last_error: str | None

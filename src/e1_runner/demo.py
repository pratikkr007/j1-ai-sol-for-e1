import tempfile
from pathlib import Path
from .store import TaskStore
from .scheduler import Scheduler
from .models import TaskStatus

def main():
    with tempfile.TemporaryDirectory() as d:
        s=TaskStore(Path(d)/"tasks.db")
        s.add_task("A","Add database column","feature/add-column")
        s.add_task("B","Add API endpoint","feature/api-endpoint")
        s.add_dependency("B","A")
        runner=Scheduler(s,lambda t: print("Create",t.branch,"from",t.base_branch),
                         lambda t: print("Start agent for",t.id))
        print("First:",runner.run_one("worker-1"))
        s.transition("A",TaskStatus.PR_OPEN,worker_id="worker-1")
        print("B stays blocked until A is merged.")
        s.transition("A",TaskStatus.MERGED)
        print("Second:",runner.run_one("worker-1"))

if __name__=="__main__": main()

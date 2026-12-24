"""AIR-01 e2e helper run inside airflow-scheduler (the repository is mounted at its host path).

  python3 air01_af.py run-state <dag> <run_id>
  python3 air01_af.py wait-run <dag> <run_id> <timeout_s>
  python3 air01_af.py ti <dag> <run_id> <task>                 -> JSON state/try/start/end
  python3 air01_af.py wait-ti <dag> <run_id> <task> <state[,state]> <timeout_s>
  python3 air01_af.py xcom <dag> <run_id> <task>
  python3 air01_af.py mark-failed <dag> <run_id> <task>        -> like "Mark failed" in the UI
  python3 air01_af.py runs <dag>                               -> JSON runs with start/end/state
"""
import json
import sys
import time

from airflow.models import DagRun, TaskInstance, XCom
from airflow.utils.session import create_session
from airflow.utils.state import DagRunState, TaskInstanceState

TERMINAL = {DagRunState.SUCCESS, DagRunState.FAILED}


def run_state(dag, run):
    with create_session() as s:
        dr = s.query(DagRun).filter_by(dag_id=dag, run_id=run).one_or_none()
        return None if dr is None else str(dr.state)


def ti_info(dag, run, task):
    with create_session() as s:
        ti = s.query(TaskInstance).filter_by(dag_id=dag, run_id=run, task_id=task).one_or_none()
        if ti is None:
            return {"state": None}
        return {"state": None if ti.state is None else str(ti.state), "try_number": ti.try_number,
                "start": ti.start_date.isoformat() if ti.start_date else None,
                "end": ti.end_date.isoformat() if ti.end_date else None}


def main(argv):
    cmd = argv[0]
    if cmd == "run-state":
        print(run_state(argv[1], argv[2]))
    elif cmd == "wait-run":
        end = time.time() + int(argv[3])
        while time.time() < end:
            state = run_state(argv[1], argv[2])
            if state in TERMINAL:
                print(state)
                return 0
            time.sleep(3)
        print(f"TIMEOUT ({run_state(argv[1], argv[2])})")
        return 1
    elif cmd == "ti":
        print(json.dumps(ti_info(argv[1], argv[2], argv[3])))
    elif cmd == "wait-ti":
        wanted, end = set(argv[4].split(",")), time.time() + int(argv[5])
        while time.time() < end:
            info = ti_info(argv[1], argv[2], argv[3])
            if info["state"] in wanted:
                print(json.dumps(info))
                return 0
            time.sleep(1)
        print("TIMEOUT " + json.dumps(ti_info(argv[1], argv[2], argv[3])))
        return 1
    elif cmd == "xcom":
        with create_session() as s:
            value = XCom.get_one(dag_id=argv[1], run_id=argv[2], task_id=argv[3], session=s)
        print(value if value is not None else "")
    elif cmd == "mark-failed":
        with create_session() as s:
            ti = s.query(TaskInstance).filter_by(dag_id=argv[1], run_id=argv[2], task_id=argv[3]).one()
            ti.set_state(TaskInstanceState.FAILED, session=s)
        print("marked failed")
    elif cmd == "runs":
        with create_session() as s:
            runs = s.query(DagRun).filter_by(dag_id=argv[1]).order_by(DagRun.id).all()
            print(json.dumps([{"run_id": r.run_id, "state": str(r.state),
                               "start": r.start_date.isoformat() if r.start_date else None,
                               "end": r.end_date.isoformat() if r.end_date else None} for r in runs]))
    else:
        print(__doc__)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

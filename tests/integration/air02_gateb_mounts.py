"""Content-bound Docker Desktop DAG mount verification for Gate B harness only."""
from pathlib import PurePosixPath
import re
class MountError(RuntimeError):pass

def need(value,reason):
    if not value:raise MountError(reason)

def verify_dag_bind(mounts,resolved,expected_source,daemon,identity,host_files,mounted_files):
    need(type(mounts) is list and type(expected_source) is str and PurePosixPath(expected_source).is_absolute(),"bounded exact DAG mount/source required")
    found=[m for m in mounts if type(m) is dict and m.get("Destination")=="/opt/airflow/dags"]
    need(len(found)==1,"missing or ambiguous actual DAG bind")
    mount=found[0]
    need(mount.get("Type")=="bind" and mount.get("RW") is False,"actual DAG bind must be read-only")
    need(resolved=={"type":"bind","source":expected_source,"target":"/opt/airflow/dags","read_only":True},"resolved declared DAG bind differs")
    need(type(host_files) is dict and 0<len(host_files)<=128 and host_files==mounted_files,"complete actual mounted DAG bytes differ from host")
    for name,digest in host_files.items():
        need(type(name) is str and not PurePosixPath(name).is_absolute() and '..' not in PurePosixPath(name).parts and type(digest) is str and re.fullmatch(r'[0-9a-f]{64}',digest),"unknown DAG manifest path/digest")
    need(type(daemon) is dict and type(identity) is dict and bool(daemon.get('ID')) and daemon.get('ID')==identity.get('daemon_id'),"actual host daemon differs from bound deployment")
    if mount.get('Source')==expected_source:verification='direct-bind'
    else:
        need(type(mount.get('Source')) is str and re.fullmatch(r'/run/desktop/mnt/host/wsl/docker-desktop-bind-mounts/Ubuntu/[0-9a-f]{64}',mount['Source']) is not None,'unrecognized opaque DAG mount source')
        need(identity.get('platform')=='docker-desktop' and daemon.get('OperatingSystem')=='Docker Desktop' and daemon.get('OSType')=='linux','opaque DAG mount requires actual bound local Docker Desktop Linux platform')
        verification='docker-desktop-bridge'
    return {'verification':verification,'actual_dag_bind':{k:mount.get(k) for k in ('Type','Source','Destination','RW')},'declared_dag_bind':resolved,'daemon_platform':{k:daemon.get(k) for k in ('ID','OperatingSystem','OSType','Name')},'complete_host_mounted_files':host_files,'full_directory_bytes_equal':True}

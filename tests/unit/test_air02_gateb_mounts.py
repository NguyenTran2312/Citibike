import copy
import unittest
import importlib.util
from pathlib import Path
_gateb_spec=importlib.util.spec_from_file_location('_unit_air02_gateb_mounts',Path(__file__).resolve().parents[2]/'tests/integration/air02_gateb_mounts.py')
_gateb_module=importlib.util.module_from_spec(_gateb_spec);_gateb_spec.loader.exec_module(_gateb_module)
MountError=_gateb_module.MountError
verify_dag_bind=_gateb_module.verify_dag_bind
class DagMountBinding(unittest.TestCase):
    def values(self):
        return {"mounts":[{"Type":"bind","Source":"/run/desktop/mnt/host/wsl/docker-desktop-bind-mounts/Ubuntu/"+"a"*64,"Destination":"/opt/airflow/dags","RW":False}],"resolved":{"type":"bind","source":"/owned/tests/integration/air02_dags","target":"/opt/airflow/dags","read_only":True},"expected_source":"/owned/tests/integration/air02_dags","daemon":{"ID":"bound-daemon","OperatingSystem":"Docker Desktop","OSType":"linux"},"identity":{"platform":"docker-desktop","daemon_id":"bound-daemon"},"host_files":{"air02_test_pipeline.py":"1"*64},"mounted_files":{"air02_test_pipeline.py":"1"*64}}
    def check(self,v):return verify_dag_bind(**v)
    def test_recognized_desktop_bridge_requires_actual_content_and_daemon_binding(self):
        self.assertEqual(self.check(self.values())["verification"],"docker-desktop-bridge")
    def test_direct_mount_with_same_readonly_content_is_accepted(self):
        v=self.values();v["mounts"][0]["Source"]=v["expected_source"]
        self.assertEqual(self.check(v)["verification"],"direct-bind")
    def test_missing_ambiguous_writable_or_wrong_destination_mount_is_rejected(self):
        for mutation in ("missing","duplicate","writable","destination"):
            v=self.values()
            if mutation=="missing":v["mounts"]=[]
            elif mutation=="duplicate":v["mounts"]*=2
            elif mutation=="writable":v["mounts"][0]["RW"]=True
            else:v["mounts"][0]["Destination"]="/other"
            with self.subTest(mutation=mutation):
                with self.assertRaises(MountError):self.check(v)
    def test_unrecognized_proxy_or_other_host_source_is_rejected(self):
        for source in ("/other","/run/desktop/mnt/host/wsl/docker-desktop-bind-mounts/Other/"+"a"*64,"/run/desktop/mnt/host/wsl/docker-desktop-bind-mounts/Ubuntu/../other"):
            v=self.values();v["mounts"][0]["Source"]=source
            with self.assertRaises(MountError):self.check(v)
    def test_wrong_declared_source_readonly_or_type_is_rejected(self):
        for key,value in (("source","/other"),("read_only",False),("type","volume")):
            v=self.values();v["resolved"][key]=value
            with self.assertRaises(MountError):self.check(v)
    def test_changed_missing_or_empty_mounted_bytes_are_rejected(self):
        for contents in ({},{"air02_test_pipeline.py":"2"*64},{"air02_test_pipeline.py":"1"*64,"rogue.zip":"3"*64}):
            v=self.values();v["mounted_files"]=contents
            with self.assertRaises(MountError):self.check(v)
    def test_unknown_or_changed_daemon_platform_is_rejected(self):
        for key,value in (("ID","foreign-daemon"),("OperatingSystem","foreign"),("OSType","windows")):
            v=self.values();v["daemon"][key]=value
            with self.assertRaises(MountError):self.check(v)
if __name__=="__main__":unittest.main()

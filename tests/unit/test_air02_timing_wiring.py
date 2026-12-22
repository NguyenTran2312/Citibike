"""AIR02 observation/fetch wiring preserves default legacy calls."""
import argparse
import unittest
from types import SimpleNamespace
from unittest import mock
from tests.unit import test_air01_launcher as f
j=f.job

class TimingWiring(unittest.TestCase):
    def test_only_admitted_run_gets_bounded_reader_and_observation_adapter(self):
        cfg=f.cfg();ctx=f.ctx();original=object();wrapped=object()
        reader=lambda url: {"activeapps": []}
        support=lambda name: SimpleNamespace(wrap=lambda module,docker: wrapped) if name=="air02_docker" else SimpleNamespace(bounded_fetch=reader)
        args=argparse.Namespace(job="download",month="2026-01",scenario=None,deadline_seconds=60,expected_bronze_snapshot_id=None)
        for admitted in (False,True):
            callback=(lambda: (True,[])) if admitted else None
            with self.subTest(admitted=admitted), mock.patch.object(j,"load_config",return_value=cfg), mock.patch.object(j,"load_context",return_value=ctx), mock.patch.object(j,"_resource_admission",return_value=(callback,{})), mock.patch.object(j,"_air02_support",side_effect=support) as loader, mock.patch.object(j,"run_job",return_value=j.Outcome(0,"SUCCEEDED",0)) as run, mock.patch.object(j,"emit"):
                self.assertEqual(j.cmd_run(args,{},original,j.StopFlag()),0)
                if admitted:
                    self.assertIs(run.call_args.args[6],wrapped)
                    self.assertIs(run.call_args.kwargs["fetch"],reader)
                else:
                    self.assertIs(run.call_args.args[6],original)
                    self.assertNotIn("fetch",run.call_args.kwargs)
                    loader.assert_not_called()

    def test_infrastructure_fetch_is_opt_in_and_reused_for_preflight(self):
        docker=mock.Mock();docker.call.return_value=SimpleNamespace(returncode=0,stdout="[]",stderr="")
        cfg=f.cfg();reader=mock.Mock(return_value={"activeapps":[]})
        with mock.patch.object(j,"load_config",return_value=cfg), mock.patch.object(j,"load_context",side_effect=j.UsageError("no task")), mock.patch.object(j,"check_services",return_value=[]), mock.patch.object(j,"check_spark_capacity",return_value=[]), mock.patch.object(j,"preflight",return_value=(True,[])) as preflight, mock.patch.object(j,"fetch_master",return_value={}) as legacy, mock.patch.object(j,"emit"):
            self.assertEqual(j.cmd_check_infra(None,{},docker,j.StopFlag(),fetch=reader),0)
            reader.assert_called_once_with(cfg.spark_master_url)
            legacy.assert_not_called()
            self.assertIs(preflight.call_args.args[3],reader)
            preflight.reset_mock()
            self.assertEqual(j.cmd_check_infra(None,{},docker,j.StopFlag()),0)
            legacy.assert_called_once_with(cfg.spark_master_url)
            self.assertEqual(len(preflight.call_args.args),3)

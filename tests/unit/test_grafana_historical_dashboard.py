"""Provisioning boundary. Actual panel SQL is exercised by the Trino fixture check."""
import json
import pathlib
import re
import unittest

GRAFANA = pathlib.Path(__file__).parents[2] / 'infra/grafana'


class HistoricalDashboardTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dashboard = json.loads((GRAFANA / 'dashboards/citibike-historical.json').read_text())
        cls.panels = cls.dashboard['panels']

    def test_required_seven_panels_and_stable_uid(self):
        self.assertEqual(self.dashboard['uid'], 'citibike-historical')
        self.assertEqual([p['id'] for p in self.panels], list(range(1, 8)))
        self.assertEqual([p['type'] for p in self.panels],
                         ['stat', 'stat', 'barchart', 'barchart', 'table', 'table', 'table'])

    def test_plugin_boundary_gold_and_filters_everywhere(self):
        for panel in self.panels:
            with self.subTest(panel=panel['id']):
                self.assertEqual(panel['datasource'], {'type': 'trino-datasource', 'uid': 'citibike-trino'})
                self.assertEqual(len(panel['targets']), 1)
                target = panel['targets'][0]
                self.assertEqual(target['format'], 1)
                self.assertNotIn('rawSql', target)
                sql = target['rawSQL']
                self.assertIn('iceberg.gold.station_hourly_metrics', sql)
                self.assertNotIn('iceberg.silver', sql)
                self.assertNotIn('approx_', sql.lower())
                for token in ('${__from}', '${__to}', '${station:sqlstring}'):
                    self.assertIn(token, sql)
                self.assertEqual('${direction:sqlstring}' in sql, panel['id'] in (3, 4))
                self.assertIn('America/New_York', sql)

    def test_local_timezone_exclusive_range_documented(self):
        self.assertEqual(self.dashboard['timezone'], 'America/New_York')
        self.assertEqual(self.dashboard['time'], {'from': '2026-01-01T05:00:00Z', 'to': '2026-11-01T04:00:00Z'})
        for term in ('[from,to)', 'bucket', 'START', 'END'):
            self.assertIn(term, self.dashboard['description'])

    def test_station_identity_and_direction_variable(self):
        variables = {v['name']: v for v in self.dashboard['templating']['list']}
        self.assertEqual(set(variables), {'station', 'direction'})
        station = variables['station']
        self.assertTrue(station['multi'])
        self.assertTrue(station['includeAll'])
        self.assertEqual(station['allValue'], "'__all'")
        self.assertIn('__text', station['query']['rawSQL'])
        self.assertIn('__value', station['query']['rawSQL'])
        self.assertIn('id:', station['query']['rawSQL'])
        self.assertIn('null:', station['query']['rawSQL'])
        direction = variables['direction']
        self.assertEqual(direction['current']['value'], 'START')
        self.assertEqual(direction['query'], 'START,END')

    def test_datasource_schema_is_gold_live_preserved(self):
        text = (GRAFANA / 'datasources.yml').read_text()
        trino = text[text.index('uid: citibike-trino'):]
        self.assertRegex(trino, r'schema: gold\b')
        self.assertIn('uid: citibike-postgres', text)


if __name__ == '__main__':
    unittest.main()

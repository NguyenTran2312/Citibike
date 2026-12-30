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

    def test_required_panels_and_stable_uid(self):
        self.assertEqual(self.dashboard['uid'], 'citibike-historical')
        self.assertEqual([p['id'] for p in self.panels], list(range(1, 9)))
        self.assertEqual([p['type'] for p in self.panels],
                         ['stat', 'stat', 'barchart', 'barchart', 'table', 'table', 'table', 'table'])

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
                self.assertEqual('${direction:sqlstring}' in sql, panel['id'] in (3, 4, 8))
                self.assertIn('America/New_York', sql)

    def test_local_timezone_exclusive_range_documented(self):
        self.assertEqual(self.dashboard['timezone'], 'America/New_York')
        self.assertEqual(self.dashboard['time'], {'from': '2026-01-01T05:00:00Z', 'to': '2026-12-01T05:00:00Z'})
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

    def test_bar_charts_have_complete_rendering_options(self):
        # Grafana 12.3 provisioned partial options produced empty plot roots even
        # with valid data. Require the rendering inputs used by BarChartPanel;
        # changing cosmetic widths remains allowed within the supported range.
        for panel in self.panels:
            if panel['type'] != 'barchart':
                continue
            with self.subTest(panel=panel['id']):
                options = panel['options']
                for key in ('barWidth', 'groupWidth'):
                    self.assertIn(key, options)
                    self.assertIsInstance(options[key], (int, float))
                    self.assertGreater(options[key], 0)
                    self.assertLessEqual(options[key], 1)
                self.assertIn(options.get('stacking'), ('none', 'normal', 'percent'))
                self.assertIsInstance(options.get('fullHighlight'), bool)
                self.assertIsInstance(options.get('xTickLabelRotation'), (int, float))
                self.assertIsInstance(options.get('xTickLabelSpacing'), (int, float))
                # Grafana 12.3 truncates labels to this length, so 0 shows every
                # category as '...'. Leave it unset or allow a full 'Mon'/'00'.
                if 'xTickLabelMaxLength' in options:
                    self.assertGreaterEqual(options['xTickLabelMaxLength'], 3)
                self.assertEqual(options['xField'],
                                 'hour_of_day' if panel['id'] == 3 else 'weekday')
                self.assertFalse(options['legend'].get('showLegend', True))
                self.assertIn(options['legend']['displayMode'], ('list', 'table'))

    def test_station_peak_hours_share_one_colour_scale(self):
        panel = self.panels[7]
        sql = panel['targets'][0]['rawSQL']
        for hour in range(24):
            self.assertIn(f'(WHERE h.trip_hour = {hour})', sql)
            self.assertIn(f'AS "{hour:02d}"', sql)
        scale = [{p['id']: p['value'] for p in o['properties']}
                 for o in panel['fieldConfig']['overrides'] if o['matcher']['id'] == 'byRegexp']
        # Fixed limits keep one colour meaning across hours and stations.
        self.assertEqual([(s['min'], s['max']) for s in scale], [(0, 20)])

    def test_panels_do_not_overlap(self):
        cells = [(x, y) for p in self.panels for g in [p['gridPos']]
                 for x in range(g['x'], g['x'] + g['w']) for y in range(g['y'], g['y'] + g['h'])]
        self.assertEqual(len(cells), len(set(cells)))

    def test_string_dimensions_keep_exact_display_and_counts_are_numeric(self):
        # String unit prevents Grafana from reinterpreting identifiers such as
        # 5000.10/5000.1/00007, numeric station names and zero-padded hour labels.
        # Only numeric fields may receive locale/decimal formatting.
        for panel in self.panels:
            if panel['type'] == 'stat':
                continue
            with self.subTest(panel=panel['id']):
                config = panel['fieldConfig']
                self.assertEqual(config['defaults'].get('unit'), 'string')
                self.assertNotIn('decimals', config['defaults'])
                numeric = []
                for override in config['overrides']:
                    properties = {p['id']: p['value'] for p in override['properties']}
                    if properties.get('unit') != 'string' and 'unit' in properties:
                        self.assertEqual(override['matcher'],
                                         {'id': 'byType', 'options': 'number'})
                    if override['matcher'] == {'id': 'byType', 'options': 'number'}:
                        numeric.append(properties)
                self.assertEqual(len(numeric), 1)
                self.assertEqual(numeric[0].get('unit'), 'locale')
                self.assertEqual(numeric[0].get('decimals'), 0)

    def test_datasource_schema_is_gold_live_preserved(self):
        text = (GRAFANA / 'datasources.yml').read_text()
        trino = text[text.index('uid: citibike-trino'):]
        self.assertRegex(trino, r'schema: gold\b')
        self.assertIn('uid: citibike-postgres', text)


if __name__ == '__main__':
    unittest.main()

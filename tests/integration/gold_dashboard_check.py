"""Destructive fixture setup: run ONLY in a dedicated empty test catalog.

Usage: CITIBIKE_GOLD_FIXTURE=owned-empty-catalog python tests/integration/gold_dashboard_check.py
Requires Trino Python client; never uses existing development tables as fixtures.
"""
import json
import os
from pathlib import Path
import trino


def verify(connection):
    cursor = connection.cursor()
    def query(sql):
        cursor.execute(sql)
        return [list(row) for row in cursor.fetchall()]
    # Refuse rather than overwrite any pre-existing Gold schema.
    schemas = [row[0] for row in query('SHOW SCHEMAS FROM iceberg')]
    if 'gold' in schemas:
        raise RuntimeError('fixture requires an empty owned catalog without gold schema')
    query('CREATE SCHEMA iceberg.gold')
    query("CREATE TABLE iceberg.gold.station_hourly_metrics (station_id varchar, trip_date date, trip_hour integer, direction varchar, trip_count bigint)")
    query("CREATE TABLE iceberg.gold.station_id_bridge_current (trip_station_id varchar, gbfs_station_name varchar)")
    query("INSERT INTO iceberg.gold.station_id_bridge_current VALUES ('A', 'Shared label'), ('B', 'Shared label')")
    query("""INSERT INTO iceberg.gold.station_hourly_metrics VALUES
      ('A', DATE '2026-01-01', 0, 'START', 3),
      ('B', DATE '2026-01-01', 0, 'START', 5),
      (NULL, DATE '2026-01-01', 0, 'START', 7),
      ('O''Brien', DATE '2026-01-01', 23, 'START', 11),
      ('A', DATE '2026-01-01', 0, 'END', 2),
      ('B', DATE '2026-01-02', 0, 'END', 13),
      (NULL, DATE '2026-01-02', 0, 'END', 17),
      ('A', DATE '2025-12-31', 23, 'START', 101),
      ('A', DATE '2026-11-01', 0, 'START', 103),
      ('A', DATE '2026-03-08', 1, 'START', 19),
      ('A', DATE '2026-03-08', 3, 'START', 23)""")
    dashboard=json.loads((Path(__file__).resolve().parents[2]/'infra/grafana/dashboards/citibike-historical.json').read_text())
    def panels(station="'__all'", direction='START', start=1767243600000, end=1793505600000):
        result={}
        for p in dashboard['panels']:
            sql=p['targets'][0]['rawSQL'].replace('${__from}',str(start)).replace('${__to}',str(end))
            sql=sql.replace('${station:sqlstring}',station).replace('${direction:sqlstring}',"'"+direction+"'")
            result[p['id']]=query(sql)
        return result
    result=panels()
    assert result[1]==[[68]],result[1]
    assert result[2]==[[32]],result[2]
    assert len(result[3])==24 and result[3][0]==['00',15] and result[3][1]==['01',19] and result[3][3]==['03',23] and result[3][23]==['23',11],result[3]
    assert result[4]==[['Mon',0],['Tue',0],['Wed',0],['Thu',26],['Fri',0],['Sat',0],['Sun',42]],result[4]
    assert result[5]==[['A','Shared label',45],["O'Brien","O'Brien",11],['B','Shared label',5]],result[5]
    assert result[6]==[['B','Shared label',13],['A','Shared label',2]],result[6]
    assert [None,'(unknown station)',7,17] in result[7],result[7]
    assert len(result[7])==4,result[7]
    # Peak hours: each station's share by hour; the NULL station is excluded and shared names keep the ID.
    peak={row[0]:(row[1],[round(v,2) for v in row[2:]]) for row in result[8]}
    assert [row[0] for row in result[8]]==['Shared label [A]',"O'Brien",'Shared label [B]'],result[8]
    assert peak['Shared label [A]'][0]=='03:00' and peak['Shared label [A]'][1][:4]==[6.67,42.22,0.0,51.11],peak
    assert peak["O'Brien"]==('23:00',[0.0]*23+[100.0]),peak
    assert all(len(v[1])==24 and abs(sum(v[1])-100)<0.1 for v in peak.values()),peak
    selected=panels("'id:A','id:B'",'END')
    assert selected[1]==[[50]] and selected[2]==[[15]],selected
    assert [row[:2] for row in selected[8]]==[['Shared label [B]','00:00'],['Shared label [A]','00:00']],selected[8]
    assert selected[3][0]==['00',15] and sum(r[1] for r in selected[3])==15,selected[3]
    assert selected[4][3:5]==[['Thu',2],['Fri',13]],selected[4]
    unknown=panels("'null:'")
    assert unknown[1]==[[7]] and unknown[2]==[[17]] and unknown[5]==[] and unknown[6]==[] and unknown[8]==[],unknown
    assert panels("'id:O''Brien'")[1]==[[11]]
    # NY midnight is 05:00Z in January; [00,01) contains only the 00 bucket.
    edge=panels(start=1767243600000,end=1767247200000)
    assert edge[1]==[[15]] and edge[2]==[[2]],edge
    # Nonhour range [00:30,01:00) excludes the 00 bucket by the documented semantics.
    assert panels(start=1767245400000,end=1767247200000)[1]==[[0]]
    # Spring-forward [01:00,04:00) local = [06:00,08:00) UTC, 2 real hours.
    assert panels(start=1772949600000,end=1772956800000)[1]==[[42]]
    # Session zone must not change local bucket selection.
    query("SET TIME ZONE 'Asia/Ho_Chi_Minh'")
    assert panels()==result
    variables=query(dashboard['templating']['list'][0]['query']['rawSQL'])
    assert ['Shared label [A]','id:A'] in variables and ['Shared label [B]','id:B'] in variables
    assert ['(unknown station)','null:'] in variables
    return {'verdict':'PASS','panels':result,'station_options':variables,
            'checks':'eight actual SQL queries; NULL, identity, apostrophe, START/END, exclusive/hour/DST edges, non-NY session'}


if __name__=='__main__':
    if os.getenv('CITIBIKE_GOLD_FIXTURE')!='owned-empty-catalog':
        raise SystemExit('Refused: explicitly select an owned empty catalog fixture')
    connection=trino.dbapi.connect(host=os.getenv('TRINO_HOST','trino'),port=8080,user='gold-dashboard-fixture',catalog='iceberg')
    try:
        result=verify(connection)
        print(json.dumps(result,indent=2))
        if os.getenv('GOLD_CHECK_OUTPUT'):
            Path(os.environ['GOLD_CHECK_OUTPUT']).write_text(json.dumps(result,indent=2))
    finally:
        connection.close()

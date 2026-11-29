"""D presentation/API checks. C retains ownership of persistence semantics."""
import sys
import json
import tempfile
import unittest
from unittest.mock import patch
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'src'))
from ev_stream.generation.common import read_events
from ev_stream.storage import EventStore
from ev_stream.dashboard.model import (DashboardModel, TransportStatus, charger_summary, display_name,
                                      health_to_status, select_session, short_address, station_status)
from ev_stream.dashboard.app import create_app, energy_figure, details, popup_live, history_text


class PresentationTests(unittest.TestCase):
    def test_unknown_is_not_idle(self):
        self.assertEqual(station_status(dict(active_sessions=0, completed_sessions=0, price_time=None)), 'unknown')
        self.assertEqual(station_status(dict(active_sessions=0, completed_sessions=0, price_time='2026-09-14')), 'idle')
        self.assertEqual(station_status(dict(active_sessions=1, completed_sessions=0, price_time=None)), 'active')

    def test_completed_session_retention_and_station_switch(self):
        retained = dict(station_id='s1', session_id='session', label='Connector 2 · Active')
        options, value, saved = select_session([], 's1', 'session', retained)
        self.assertEqual(value, 'session')
        self.assertIn('Completed', options[0]['label'])
        self.assertEqual(select_session([], 's2', 'session', retained)[1], None)

    def test_energy_curve_uses_readings_not_running_sum(self):
        points = [dict(event_time=f'2026-09-14T00:{minute}:00+00:00', energy_kwh=Decimal(energy))
                  for minute, energy in [('00','2.1'),('05','4.2'),('10','6.3')]]
        fig = energy_figure(points, 's')
        self.assertEqual(list(fig.data[0].y), [2.1,4.2,6.3])
        self.assertIn('UTC', fig.layout.xaxis.title.text)

    def test_transport_status_is_explicit_and_counts_rejections(self):
        status = TransportStatus()
        self.assertEqual(status.snapshot()['connection'], 'Not connected')
        status.delivery({'status':'accepted'}, '2026-09-14T12:00:00+00:00')
        status.delivery({'status':'accepted'}, '2026-09-14T10:00:00+00:00')
        status.delivery({'status':'rejected'})
        result = status.snapshot()
        self.assertEqual((result['deliveries'], result['accepted'], result['rejected']), (3,2,1))
        self.assertEqual(result['event_time'], '2026-09-14T12:00:00+00:00')


    def test_synthetic_display_name_and_charger_summary(self):
        self.assertEqual(short_address('25 Danks St Waterloo NSW 2017'), '25 Danks St Waterloo')
        self.assertEqual(short_address('162 Rouse St, Tenterfield NSW 2372, Australia'), '162 Rouse St, Tenterfield')
        self.assertEqual(short_address('7 Bungan St, Sydney, 2103'), '7 Bungan St, Sydney')
        self.assertTrue(short_address('x' * 80).endswith('\u2026'))
        row = dict(station_id='s1', name=None, operator='Tesla', address='25 Danks St Waterloo NSW 2017',
                   charger_type='DC', max_kw=175.0, connectors=4, plug_types=None)
        self.assertEqual(display_name(row), 'Tesla \u00b7 25 Danks St Waterloo')
        self.assertEqual(display_name(dict(row, name='Zig Zag Railway')), 'Zig Zag Railway')
        self.assertEqual(display_name(dict(station_id='s1')), 's1')
        self.assertEqual(charger_summary(row), 'DC \u00b7 175 kW \u00b7 4 connectors')
        self.assertIsNone(charger_summary(dict(station_id='s1')))
        self.assertIn('Not available', str(details(row)))  # missing plug types are not invented

    def test_popup_has_current_and_historical_metric_and_curve(self):
        row = dict(station_id='s1', price_per_kwh=0.71, price_time=None, active_sessions=1, connectors=4,
                   completed_sessions=12, total_energy_kwh=Decimal('326.76'))
        text = str(popup_live(row))
        self.assertIn('AUD 0.71/kWh', text)
        self.assertIn('1 / 4 connectors occupied', text)
        self.assertIn('History: 12 completed sessions', text)
        self.assertIn('326.76 kWh', text)
        self.assertEqual(history_text(dict(completed_sessions=1, total_energy_kwh=5)), 'History: 1 completed session \u00b7 5.00 kWh')
        self.assertNotIn('Charging progress', text)
        points = [dict(event_time='2026-09-14T00:00:00+00:00', energy_kwh=Decimal('2.1')),
                  dict(event_time='2026-09-14T00:05:00+00:00', energy_kwh=Decimal('4.2'))]
        with_curve = popup_live(row, points, 'Connector 2 \u00b7 Active')
        self.assertIn('Charging progress (kWh) \u00b7 Connector 2', str(with_curve))
        graph = with_curve[-1]
        self.assertEqual(list(graph.figure.data[0].y), [2.1, 4.2])

    def test_b_health_maps_to_transport_status(self):
        health = dict(connected=True, failed=False, error=None, revision=2,
                      deliveries={'deliveries': 4, 'accepted': 2, 'duplicate': 1, 'rejected': 1},
                      last_result=None)
        status = health_to_status(health)
        self.assertIn('MQTT subscribed', status['connection'])
        self.assertEqual((status['deliveries'], status['accepted'], status['duplicates'], status['rejected']), (4, 2, 1, 1))
        self.assertIsNone(status['last_received'])
        failed = health_to_status(dict(connected=False, failed=True, error='broker refused', deliveries={}))
        self.assertEqual((failed['connection'], failed['error'], failed['deliveries']), ('Subscriber failed', 'broker refused', 0))
        self.assertIn('reconnecting', health_to_status(dict(connected=False, failed=False, deliveries={}))['connection'])

    def test_run_dashboard_uses_runtime_store_and_health(self):
        from ev_stream.dashboard import app as app_module
        runtime = type('Runtime', (), {})()
        runtime.store = object()
        runtime.health = lambda: dict(connected=True, failed=False, error=None, deliveries={'deliveries': 1})
        captured = {}
        class FakeApp:
            def run(self, **kwargs):
                captured['run'] = kwargs
        def fake_create(store, **kwargs):
            captured['store'], captured['kwargs'] = store, kwargs
            return FakeApp()
        with patch.object(app_module, 'create_app', fake_create):
            app_module.run_dashboard(runtime)
        self.assertIs(captured['store'], runtime.store)
        self.assertEqual(captured['kwargs']['mode'], 'live')
        self.assertEqual(captured['kwargs']['status_provider']()['deliveries'], 1)
        self.assertFalse(captured['run']['debug'])


class DashboardStoreTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.demo = list(read_events(ROOT / 'data/events/demo_events.jsonl'))
        cls.sid = cls.demo[0]['station_id']

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.store = EventStore(Path(self.tmp.name) / 'dashboard.duckdb')
        self.model = DashboardModel(self.store, mode='live')

    def tearDown(self):
        self.store.close()
        self.tmp.cleanup()

    def test_full_visible_lifecycle_and_duplicate(self):
        self.assertTrue(all(station_status(r)=='unknown' for r in self.model.snapshot()['stations']))
        self.store.ingest(self.demo[0])
        self.assertEqual(station_status(self.model.snapshot()['selected']), 'idle')
        self.store.ingest_many(self.demo[1:5])
        active = self.model.snapshot()
        self.assertEqual(active['metrics']['active_sessions'], 1)
        self.assertEqual(len(active['curve']), 3)
        self.assertEqual(station_status(active['selected']), 'active')
        self.store.ingest_many(self.demo[5:])
        done = self.model.snapshot(self.sid, active['session'], active['retained'])
        self.assertEqual(done['metrics']['completed_sessions'], 1)
        self.assertEqual(done['metrics']['total_energy_kwh'], Decimal('35.74'))
        self.assertEqual(len(done['curve']), 3)
        self.assertEqual(station_status(done['selected']), 'idle')
        self.store.ingest(self.demo[0])
        self.assertEqual(self.model.snapshot()['metrics']['stored_events'], 7)

    def test_offline_does_not_claim_mqtt_connection(self):
        self.assertEqual(DashboardModel(self.store).snapshot()['transport']['connection'], 'Offline snapshot')
        self.assertIn('not supplied', self.model.snapshot()['transport']['connection'])

    def test_app_layout_routes_and_update_callback(self):
        self.store.ingest_many(self.demo[:5])
        app = create_app(self.store, mode='live')
        client = app.server.test_client()
        self.assertEqual(client.get('/').status_code, 200)
        layout = client.get('/_dash-layout')
        self.assertEqual(layout.status_code, 200)
        serialized = layout.get_data(as_text=True)
        # Live mode renders only stations with received events (demo[:5] covers one station).
        self.assertEqual(serialized.count('"type":"station-marker"'), 1)
        self.assertIn('1 of 431 stations with received events', serialized)
        self.assertIn('station-map', serialized)
        callback = next(v['callback'].__wrapped__ for k,v in app.callback_map.items() if 'metric-active' in k)
        result = callback(0, self.sid, None, {})
        self.assertEqual(result[:3], ('1','0','0.00 kWh'))
        self.assertEqual(len(result[11].data[0].y), 3)
        self.assertEqual(result[12], 'Active')
        self.store.ingest_many(self.demo[5:])
        ended = callback(1, self.sid, result[9], result[10])
        self.assertEqual(ended[:3], ('0','1','35.74 kWh'))
        self.assertEqual(ended[12], 'Completed')
        self.assertEqual(len(ended[11].data[0].y), 3)
        cached = callback(2, self.sid, ended[9], ended[10])
        from dash.exceptions import PreventUpdate
        with self.assertRaises(PreventUpdate):
            callback(3, self.sid, ended[9], ended[10], cached[-1])

        # Exercise Dash's real wildcard-output validation, not only the Python function.
        key = next(k for k in app.callback_map if 'metric-active' in k)
        outputs = []
        for output in app.callback_map[key]['output']:
            if isinstance(output.component_id, dict):
                kind = output.component_id['type']
                outputs.append([{'id': {'type': kind, 'station_id': sid}, 'property': output.component_property}
                                for sid in [self.sid]])
            else:
                outputs.append({'id':output.component_id,'property':output.component_property})
        request = dict(output=key, outputs=outputs, changedPropIds=['refresh-clock.n_intervals'],
                       inputs=[dict(id='refresh-clock',property='n_intervals',value=0),
                               dict(id='selected-station',property='data',value=self.sid),
                               dict(id='session-select',property='value',value=None)],
                       state=[dict(id='retained-session',property='data',value={}),
                              dict(id='render-cache',property='data',value=None),
                              dict(id='visible-ids',property='data',value=[self.sid])])
        response = client.post('/_dash-update-component', json=request)
        self.assertEqual(response.status_code, 200, response.get_data(as_text=True)[:1000])
        request['state'][1]['value'] = response.get_json()['response']['render-cache']['data']
        self.assertEqual(client.post('/_dash-update-component', json=request).status_code, 204)
        with patch.object(self.store, 'metrics', side_effect=RuntimeError('test failure')):
            with self.assertLogs(app.logger, level='ERROR'):
                failed = client.post('/_dash-update-component', json=request)
        self.assertEqual(failed.status_code, 200, failed.get_data(as_text=True)[:1000])
        self.assertNotIn('metric-active', failed.get_json()['response'])
        self.assertIn('Data refresh failed', failed.get_json()['response']['dashboard-error']['children'])

    def test_live_markers_appear_only_after_events(self):
        from dash.exceptions import PreventUpdate
        app = create_app(self.store, mode='live')
        serialized = app.server.test_client().get('/_dash-layout').get_data(as_text=True)
        self.assertEqual(serialized.count('"type":"station-marker"'), 0)
        self.assertIn('0 of 431 stations with received events', serialized)
        layer = next(v['callback'].__wrapped__ for k, v in app.callback_map.items() if 'station-layer' in k)
        with self.assertRaises(PreventUpdate):
            layer(0, [], None)
        self.store.ingest(self.demo[0])
        markers, ids, count = layer(1, [], None)
        operations = markers.to_plotly_json()['operations']
        self.assertEqual((len(operations), ids, count), (1, [self.sid], '1 of 431 stations with received events'))
        self.assertEqual(operations[0]['operation'], 'Append')
        self.assertEqual(operations[0]['params']['value'].id,
                         {'type': 'station-marker', 'station_id': self.sid})
        with self.assertRaises(PreventUpdate):
            layer(2, ids, None)

    def test_new_station_appends_without_replacing_selected_popup(self):
        from dash.exceptions import PreventUpdate
        # Start with a station that sorts last; reveal earlier IDs afterwards.
        prices = [e for e in read_events(ROOT / 'data/events/acceptance_events.jsonl')
                  if e['event_type'] == 'price_update']
        by_station = {event['station_id']: event for event in prices}
        first, later = sorted(by_station, reverse=True)[:2]
        self.store.ingest(by_station[first])
        app = create_app(self.store, mode='live')
        key = next(key for key in app.callback_map if 'station-layer' in key)
        self.store.ingest(by_station[later])
        outputs = [dict(id='station-layer', property='children'), dict(id='visible-ids', property='data'),
                   dict(id='station-count', property='children')]
        request = dict(output=key, outputs=outputs,
                       changedPropIds=['refresh-clock.n_intervals'],
                       inputs=[dict(id='refresh-clock', property='n_intervals', value=1)],
                       state=[dict(id='visible-ids', property='data', value=[first]),
                              dict(id='selected-station', property='data', value=first)])
        response = app.server.test_client().post('/_dash-update-component', json=request)
        self.assertEqual(response.status_code, 200, response.get_data(as_text=True))
        result = response.get_json()['response']
        self.assertEqual(set(result), {'station-layer', 'visible-ids', 'station-count'})
        operations = result['station-layer']['children']['operations']
        self.assertEqual(len(operations), 1)
        self.assertEqual(operations[0]['operation'], 'Append')
        self.assertEqual(operations[0]['location'], [])
        self.assertEqual(operations[0]['params']['value']['props']['id']['station_id'], later)
        self.assertEqual(result['visible-ids']['data'], [first, later])
        # Existing marker, popup, selection and map viewport are not outputs.
        self.assertNotIn('selected-station', result)
        self.assertNotIn('station-map', result)
        request['state'][0]['value'] = [first, later]
        self.assertEqual(app.server.test_client().post('/_dash-update-component', json=request).status_code, 204)
        layer = app.callback_map[key]['callback'].__wrapped__
        with patch.object(self.store, 'station_state', side_effect=RuntimeError('test failure')):
            with self.assertLogs(app.logger, level='ERROR'):
                with self.assertRaises(PreventUpdate):
                    layer(2, [first, later], first)

    def test_offline_still_shows_all_stations(self):
        serialized = create_app(self.store, mode='offline').server.test_client().get('/_dash-layout').get_data(as_text=True)
        self.assertEqual(serialized.count('"type":"station-marker"'), 431)
        self.assertIn('431 simulated DC station groups', serialized)

    def test_empty_and_injection_style_selection_safe(self):
        result = self.model.snapshot("' OR 1=1 --")
        self.assertIsNone(result['selected'])
        self.assertEqual(result['curve'], [])
        self.assertIn('Waiting', details(None).children)

    def test_marker_click_uses_actual_wildcard_input(self):
        app = create_app(self.store, mode='live')
        marker_id = {'type': 'station-marker', 'station_id': self.sid}
        request = dict(output='selected-station.data',
                       outputs=dict(id='selected-station', property='data'),
                       changedPropIds=[json.dumps(marker_id,sort_keys=True,separators=(',',':'))+'.n_clicks'],
                       inputs=[[dict(id=marker_id,property='n_clicks',value=1)]], state=[])
        response = app.server.test_client().post('/_dash-update-component',json=request)
        self.assertEqual(response.status_code,200,response.get_data(as_text=True))
        self.assertEqual(response.get_json()['response']['selected-station']['data'],self.sid)
        request['inputs'][0][0]['value'] = 0
        self.assertEqual(app.server.test_client().post('/_dash-update-component',json=request).status_code,204)

    def test_marker_style_uses_mutable_path_options(self):
        self.store.ingest_many(self.demo[:5])
        app = create_app(self.store,mode='live')
        output = next(v for k,v in app.callback_map.items() if 'metric-active' in k)
        self.assertEqual(output['output'][6].component_id,'station-layer')
        callback = output['callback'].__wrapped__
        active = callback(0,self.sid,None,{})
        operations = active[6].to_plotly_json()['operations']
        style = next(o['params']['value'] for o in operations if o['location'] == [0,'props','pathOptions'])
        self.assertEqual(style,dict(color='#d68a19',fillColor='#d68a19'))
        self.store.ingest_many(self.demo[5:])
        done = callback(1,self.sid,active[9],active[10])
        operations = done[6].to_plotly_json()['operations']
        style = next(o['params']['value'] for o in operations if o['location'] == [0,'props','pathOptions'])
        self.assertEqual(style,dict(color='#16826a',fillColor='#16826a'))

    def test_query_failure_retains_values_and_invalidates_cache(self):
        app = create_app(self.store)
        callback = next(v['callback'].__wrapped__ for k,v in app.callback_map.items() if 'metric-active' in k)
        with patch.object(self.store, 'metrics', side_effect=RuntimeError('test failure')):
            with self.assertLogs(app.logger, level='ERROR'):
                failed = callback(0, None, None, {})
        from dash import no_update
        self.assertIs(failed[0], no_update)
        self.assertIn('Data refresh failed', failed[5])
        self.assertIsNone(failed[-1])

    def test_unrelated_price_keeps_selected_popup_and_chart_mounted(self):
        from dash import no_update
        events = list(read_events(ROOT / 'data/events/acceptance_events.jsonl'))
        self.store.ingest_many(events[:2])
        selected, other = events[0]['station_id'], events[1]['station_id']
        app = create_app(self.store, mode='live')
        callback = next(v['callback'].__wrapped__ for k, v in app.callback_map.items()
                        if 'metric-active' in k)
        before = callback(0, selected, None, {})
        # Simulate the actual browser JSON roundtrip, including cache numbers.
        cache = json.loads(json.dumps(before[-1]))
        update = next(e for e in reversed(events)
                      if e['station_id'] == other and e['event_type'] == 'price_update')
        self.store.ingest(update)
        after = callback(1, selected, before[9], before[10], cache)
        rows = [r for r in self.store.station_state() if station_status(r) != 'unknown']
        selected_index = [r['station_id'] for r in rows].index(selected)
        other_index = [r['station_id'] for r in rows].index(other)
        self.assertIs(after[6], no_update)
        self.assertIs(after[7], no_update)
        self.assertIs(after[11], no_update)
        self.assertEqual(after[14], '3 unique stored events')

    def test_selected_meter_updates_curve_without_resending_other_markers(self):
        from dash import no_update
        events = list(read_events(ROOT / 'data/events/acceptance_events.jsonl'))
        self.store.ingest_many(events[:5])
        selected = events[0]['station_id']
        app = create_app(self.store, mode='live')
        callback = next(v['callback'].__wrapped__ for k, v in app.callback_map.items()
                        if 'metric-active' in k)
        before = callback(0, selected, None, {})
        cache = json.loads(json.dumps(before[-1]))
        self.store.ingest(events[6])
        after = callback(1, selected, before[9], before[10], cache)
        self.assertIs(after[6], no_update)
        self.assertEqual(len(after[11].data[0].y), 2)
        self.assertEqual(after[9], before[9])
        # Returning the cache through JSON must still suppress the next frame.
        from dash.exceptions import PreventUpdate
        with self.assertRaises(PreventUpdate):
            callback(2, selected, before[9], after[10], json.loads(json.dumps(after[-1])))

    def test_independent_popup_curve_grows_and_retains_completion(self):
        from dash.exceptions import PreventUpdate
        self.store.ingest_many(self.demo[:3])
        app = create_app(self.store, mode='live')
        callback = next(v['callback'].__wrapped__ for k, v in app.callback_map.items()
                        if 'selected-popup-content' in k)
        first, cache = callback(0, None, self.sid, {}, None)
        self.assertEqual(len(first[0][-1].figure.data[0].y), 1)
        view = self.model.snapshot(self.sid)
        self.store.ingest_many(self.demo[3:5])
        grown, cache = callback(1, view['session'], self.sid, view['retained'], json.loads(json.dumps(cache)))
        self.assertEqual(len(grown[0][-1].figure.data[0].y), 3)
        self.store.ingest_many(self.demo[5:])
        done, cache = callback(2, view['session'], self.sid, view['retained'], cache)
        self.assertIn('Completed', str(done))
        self.assertIn('History: 1 completed session', str(done))
        self.assertEqual(len(done[0][-1].figure.data[0].y), 3)
        with self.assertRaises(PreventUpdate):
            callback(3, view['session'], self.sid, view['retained'], json.loads(json.dumps(cache)))

    def test_popup_is_independent_and_reopens_on_another_click(self):
        self.store.ingest_many(self.demo[:5])
        app = create_app(self.store, mode='live')
        key = next(k for k in app.callback_map if 'selected-popup-layer' in k)
        marker_id = {'type': 'station-marker', 'station_id': self.sid}
        request = dict(output=key,
                       outputs=[dict(id='selected-popup-layer', property='children'),
                                dict(id='popup-station', property='data')],
                       changedPropIds=[json.dumps(marker_id,sort_keys=True,separators=(',',':'))+'.n_clicks'],
                       inputs=[[dict(id=marker_id,property='n_clicks',value=1)]],
                       state=[dict(id='session-select',property='value',value=None),
                              dict(id='retained-session',property='data',value={})])
        client = app.server.test_client()
        response = client.post('/_dash-update-component',json=request)
        self.assertEqual(response.status_code,200,response.get_data(as_text=True))
        first = response.get_json()['response']
        self.assertNotIn('station-layer',first)
        popup = first['selected-popup-layer']['children'][0]
        self.assertEqual(popup['props']['position'],[self.model.snapshot(self.sid)['selected'][k]
                                                    for k in ('latitude','longitude')])
        request['inputs'][0][0]['value'] = 2
        second = client.post('/_dash-update-component',json=request).get_json()['response']
        self.assertNotEqual(popup['props']['id'],second['selected-popup-layer']['children'][0]['props']['id'])


if __name__ == '__main__':
    unittest.main()

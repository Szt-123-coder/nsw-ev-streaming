"""D's single-page dashboard. Inject C's shared EventStore; no direct DB writes."""
from pathlib import Path

from dash import ALL, Dash, Input, Output, Patch, State, ctx, dcc, html, no_update
from dash.exceptions import PreventUpdate
import dash_leaflet as dl
import plotly.graph_objects as go

from .model import (COLORS, LABELS, DashboardModel, charger_summary, display_name, has_source_name,
                    health_to_status, iso, station_status)


def money(value):
    return f'AUD {value:,.2f}/kWh' if value is not None else 'Not received'


def field(label, value):
    return html.Div([html.Dt(label), html.Dd(value if value not in (None, '') else 'Not available')], className='detail-row')


def history_text(row):
    """Historical metric for one station, from C's stored completed sessions."""
    count = row.get('completed_sessions') or 0
    energy = float(row.get('total_energy_kwh') or 0)
    return f"History: {count:,} completed session{'s' if count != 1 else ''} \u00b7 {energy:,.2f} kWh"


def popup_curve(points):
    """Small live cumulative-energy curve shown inside the selected station's popup."""
    fig = go.Figure(go.Scatter(x=[iso(r['event_time']) for r in points],
                               y=[float(r['energy_kwh']) for r in points],
                               mode='lines+markers', line=dict(color='#16826a', width=2), marker=dict(size=4)))
    fig.update_layout(template='plotly_white', height=92, width=236, showlegend=False,
                      margin=dict(l=30, r=8, t=4, b=20), paper_bgcolor='white', plot_bgcolor='white',
                      font=dict(family='Arial, sans-serif', size=9, color='#243449'),
                      xaxis=dict(tickformat='%H:%M', nticks=3, showgrid=False),
                      yaxis=dict(rangemode='tozero', title=None, nticks=4))
    return dcc.Graph(figure=fig, config={'displayModeBar': False, 'staticPlot': True},
                     style={'height': '92px', 'width': '236px'})


def popup_live(row, curve=None, session_label=None):
    """Live popup part: current price and occupancy, historical totals and, for the
    selected station, the live curve of its chosen session."""
    state = station_status(row)
    parts = [html.Strong(money(row.get('price_per_kwh')), className='popup-price'),
             html.Div(f"{LABELS[state]} · {row['active_sessions']} / {row['connectors']} connectors occupied"
                      if state != 'unknown' else 'Occupancy not received'),
             html.Div(history_text(row), className='popup-history'),
             html.Small('Price time (UTC): ' + (iso(row.get('price_time')) or 'Not received'))]
    if curve:
        title = 'Charging progress (kWh)' + (' \u00b7 ' + session_label if session_label else '')
        parts += [html.Div(title, className='popup-curve-title'),
                  popup_curve(curve)]
    return parts


def energy_figure(points, session=None):
    fig = go.Figure()
    if points:
        fig.add_trace(go.Scatter(x=[iso(r['event_time']) for r in points],
                                 y=[float(r['energy_kwh']) for r in points],
                                 mode='lines+markers', line=dict(color='#16826a', width=3),
                                 marker=dict(size=6), name='Cumulative energy',
                                 hovertemplate='%{x}<br>%{y:.3f} kWh<extra></extra>'))
    else:
        fig.add_annotation(text='Waiting for meter readings' if session else 'Select a station with an active session',
                           x=.5, y=.5, xref='paper', yref='paper', showarrow=False,
                           font=dict(color='#607086', size=13))
    fig.update_layout(template='plotly_white', height=265, margin=dict(l=56, r=16, t=16, b=52),
                      font=dict(family='Arial, sans-serif', size=12, color='#243449'),
                      xaxis_title='Event time (UTC)', yaxis_title='Cumulative energy (kWh)',
                      xaxis=dict(visible=bool(points)),
                      yaxis=dict(rangemode='tozero', visible=bool(points)), uirevision=session or 'empty',
                      showlegend=False, paper_bgcolor='white', plot_bgcolor='white')
    return fig


def details(row):
    if not row:
        return html.P('Waiting for received events. Click a map marker to inspect its static details.', className='empty-note')
    status = station_status(row)
    return [html.H3(display_name(row)), html.Code(row['station_id'], className='station-id'),
            html.Dl([field('Source name', row.get('name') if has_source_name(row)
                           else 'Not in A1 data; title is operator + address'),
                     field('Address', row.get('address')), field('Operator', row.get('operator')),
                     field('Plug types', row.get('plug_types')), field('Charger', charger_summary(row)),
                     field('Region', row.get('sa4_name')),
                     field('Latest price', money(row.get('price_per_kwh'))),
                     field('Simulation state', LABELS[status]),
                     field('Occupied connectors', f"{row['active_sessions']} / {row['connectors']}"
                           if status != 'unknown' else 'Not received'),
                     field('Price event (UTC)', iso(row.get('price_time')))])]


def history_panel(row, records):
    if not row:
        return html.P('No station selected.', className='empty-note')
    return [html.Div([html.Strong(f"{row['completed_sessions']:,}"), html.Span(' completed sessions'),
                      html.Span(' · '), html.Strong(f"{row['total_energy_kwh']:,.2f} kWh")], className='history-total'),
            html.Table([html.Thead(html.Tr([html.Th('Completion day (UTC)'), html.Th('Sessions'), html.Th('Energy (kWh)')])),
                        html.Tbody([html.Tr([html.Td(str(r['day_utc'])), html.Td(r['completed_sessions']),
                                            html.Td(f"{r['total_energy_kwh']:,.2f}")]) for r in records[-5:]])],
                       className='history-table') if records else html.P('No completed sessions received.', className='empty-note')]


def visible_rows(rows, mode):
    """Live mode shows a station only after an event for it has been received."""
    return list(rows) if mode == 'offline' else [r for r in rows if station_status(r) != 'unknown']


def station_count_text(visible, total, mode):
    if mode == 'offline':
        return f'{visible} simulated DC station groups'
    return f'{visible} of {total} stations with received events'


def build_marker(row, selected_id=None):
    sid = row['station_id']
    color = COLORS[station_status(row)]
    return dl.CircleMarker(
        id={'type': 'station-marker', 'station_id': sid}, className=f'station-marker {sid}',
        center=[row['latitude'], row['longitude']],
        radius=9 if sid == selected_id else 6,
        pathOptions=dict(color=color,fillColor=color), fillOpacity=.88, weight=2, n_clicks=0,
        children=[dl.Tooltip(display_name(row))])


def build_popup(row, curve=None, session_label=None, *, popup_id=None):
    """One independent popup, kept outside marker updates so it stays open."""
    return dl.Popup([
            html.Strong(display_name(row)),
            html.Small('Synthetic display name (operator + address)', className='synthetic-note')
            if not has_source_name(row) else None,
            html.P(row.get('address') or 'Address not available'),
            html.Div('Operator: ' + (row.get('operator') or 'Not available')),
            html.Div('Plug types: ' + (row.get('plug_types') or 'Not available')),
            html.Div('Charger: ' + (charger_summary(row) or 'Not available')),
            html.Div(popup_live(row, curve, session_label),
                     id={'type': 'selected-popup-content', 'index': 'current'})
        ], id=popup_id or 'selected-station-popup', position=[row['latitude'], row['longitude']],
            minWidth=240, maxWidth=340, maxHeight=300, keepInView=True,
            # Reserve room above: the live curve is added after the popup opens and pans.
            autoPanPaddingTopLeft=[16, 150], autoPanPaddingBottomRight=[16, 16])


def marker_render_key(row, selected_id, curve_key, session_label):
    """JSON-safe browser-local fingerprints for independent Leaflet updates."""
    selected = row['station_id'] == selected_id
    return {
        'style': [station_status(row), selected],
        'popup': [str(row.get('price_per_kwh')), iso(row.get('price_time')),
                  row['active_sessions'], row['connectors'],
                  row['completed_sessions'], str(row['total_energy_kwh']),
                  curve_key if selected else None, session_label if selected else None],
    }


def create_app(store, *, mode='offline', status_provider=None, refresh_ms=1000):
    """B can call this factory with its one shared store and real status provider."""
    if refresh_ms < 250:
        raise ValueError('refresh_ms must be at least 250')
    model = DashboardModel(store, mode=mode, status_provider=status_provider)
    initial = model.snapshot()
    total_stations = len(initial['stations'])
    rows = visible_rows(initial['stations'], mode)
    marker_ids = [r['station_id'] for r in rows]
    # Append-only partial updates retain existing React/Leaflet nodes without
    # registering 431 empty wildcard output containers in every browser.
    markers = [build_marker(row) for row in rows]
    legend_keys = [k for k in COLORS if mode == 'offline' or k != 'unknown']
    app = Dash(__name__, assets_folder=str(Path(__file__).parent / 'assets'),
               title='NSW EV Charging | Simulated Live', update_title=None,
               suppress_callback_exceptions=True)
    app.layout = html.Div([
        html.Header([
            html.Div([html.Div('COMP5339 · ASSIGNMENT 2', className='eyebrow'),
                      html.H1('NSW EV Charging'), html.P('Simulated charging activity, received through MQTT.'
                          if mode == 'live' else 'Stored simulation data · offline inspection.', className='subtitle')]),
            html.Div([html.Span('LIVE DEMO' if mode == 'live' else 'OFFLINE SNAPSHOT', className='mode-badge'),
                      html.Div(id='transport-status'), html.Div(id='receipt-status', className='status-secondary')], className='status-box')
        ], className='page-header'),
        html.Div(id='dashboard-error', role='alert', className='error-banner'),
        html.Section([
            html.Div([html.Div('Active sessions · current', className='metric-label'), html.Div(id='metric-active', className='metric-value'), html.Small('From received start/end events')], className='metric-card'),
            html.Div([html.Div('Completed sessions · historical', className='metric-label'), html.Div(id='metric-completed', className='metric-value'), html.Small('Sessions with both start and end')], className='metric-card'),
            html.Div([html.Div('Delivered energy · historical', className='metric-label'), html.Div(id='metric-energy', className='metric-value'), html.Small('Final session totals, not summed meters')], className='metric-card')
        ], className='metrics-grid', **{'aria-label': 'All simulated stations'}),
        html.Main([
            html.Section([
                html.Div([html.H2('Station activity'), html.Span(station_count_text(len(rows), total_stations, mode), id='station-count', className='panel-note')], className='panel-heading'),
                dl.Map([dl.TileLayer(url='https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png',
                                    attribution='&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap contributors</a>'),
                        dl.LayerGroup(markers, id='station-layer'),
                        dl.LayerGroup([], id='selected-popup-layer')], id='station-map', center=[-32.5, 148.0], zoom=6,
                       style={'height': '620px', 'width': '100%'}, attributionControl=True),
                html.Div([html.Span([html.I(style={'backgroundColor': COLORS[k]}), LABELS[k]]) for k in legend_keys], className='map-legend'),
                html.P('Marker locations and identities are inherited from A1; physical-site uniqueness was not independently verified.', className='map-note')
            ], className='map-panel'),
            html.Aside([
                html.Section([html.H2('Selected station'), html.Div(id='station-details')], className='detail-panel'),
                html.Section([html.Div([html.H2('Charging progress'), html.Span(id='session-state', className='session-state')], className='panel-heading'),
                              html.Label('Session / connector', htmlFor='session-select'),
                              dcc.Dropdown(id='session-select', options=[], value=None, clearable=False, placeholder='No active session'),
                              dcc.Graph(id='energy-curve', figure=energy_figure([]), style={'height': '265px', 'minHeight': '265px'},
                                        config={'displayModeBar': False, 'responsive': True}),
                              html.Small('Meter energy is cumulative. A completed selected curve stays visible.', className='chart-note')], className='curve-panel'),
                html.Section([html.H2('Selected station history'), html.Div(id='station-history')], className='history-panel')
            ], className='right-column')
        ], className='dashboard-grid'),
        html.Footer([html.Span('All prices AUD/kWh · chart and event times UTC · simulation, not live operator data'), html.Span(id='event-count')]),
        dcc.Store(id='selected-station', data=None), dcc.Store(id='retained-session', data={}),
        dcc.Store(id='popup-station', data=None), dcc.Store(id='popup-render-cache', data=None),
        dcc.Store(id='render-cache', data=None), dcc.Store(id='visible-ids', data=marker_ids),
        dcc.Interval(id='refresh-clock', interval=refresh_ms, n_intervals=0)
    ], className='dashboard-shell')

    @app.callback(Output('station-layer', 'children'), Output('visible-ids', 'data'), Output('station-count', 'children'),
                  Input('refresh-clock', 'n_intervals'), State('visible-ids', 'data'), State('selected-station', 'data'))
    def update_marker_layer(_tick, shown, selected):
        """Append only new markers; retain mounted markers, popups and viewport."""
        try:
            stations = store.station_state()
        except Exception:
            app.logger.exception('Marker layer refresh failed')
            raise PreventUpdate
        rows_now = visible_rows(stations, mode)
        # Keep existing children in their browser order. Inserting a station in
        # sorted order can remount a CircleMarker and close its Leaflet popup.
        existing_ids = list(shown or [])
        existing = set(existing_ids)
        additions = [row for row in rows_now if row['station_id'] not in existing]
        if not additions:
            raise PreventUpdate
        changes = Patch()
        for row in additions:
            changes.append(build_marker(row, selected))
        ids_now = existing_ids + [row['station_id'] for row in additions]
        return (changes, ids_now, station_count_text(len(ids_now), len(stations), mode))

    @app.callback(Output('selected-station', 'data'),
                  Input({'type': 'station-marker', 'station_id': ALL}, 'n_clicks'), prevent_initial_call=True)
    def select_station(clicks):
        trigger = ctx.triggered_id
        if not trigger or not ctx.triggered or not ctx.triggered[0].get('value'):
            raise PreventUpdate
        return trigger['station_id']

    @app.callback(Output('selected-popup-layer', 'children'), Output('popup-station', 'data'),
                  Input({'type': 'station-marker', 'station_id': ALL}, 'n_clicks'),
                  State('session-select', 'value'), State('retained-session', 'data'),
                  prevent_initial_call=True)
    def open_station_popup(clicks, requested, retained):
        trigger = ctx.triggered_id
        if not trigger or not ctx.triggered or not ctx.triggered[0].get('value'):
            raise PreventUpdate
        sid = trigger['station_id']
        view = model.snapshot(sid, requested, retained)
        row = view['selected']
        if not row or row['station_id'] != sid:
            raise PreventUpdate
        label = next((o['label'] for o in view['options'] if o['value'] == view['session']), None)
        # A new click identity also reopens a popup the viewer previously closed.
        popup_id = f"station-popup-{sid}-{ctx.triggered[0]['value']}"
        return [build_popup(row, view['curve'], label, popup_id=popup_id)], sid

    @app.callback(Output({'type': 'selected-popup-content', 'index': ALL}, 'children'), Output('popup-render-cache', 'data'),
                  Input('refresh-clock', 'n_intervals'), Input('session-select', 'value'),
                  State('popup-station', 'data'), State('retained-session', 'data'),
                  State('popup-render-cache', 'data'))
    def refresh_popup(_tick, requested, sid, retained, previous):
        if not sid:
            raise PreventUpdate
        try:
            view = model.snapshot(sid, requested, retained)
            row = view['selected']
            if not row or row['station_id'] != sid:
                raise PreventUpdate
            label = next((o['label'] for o in view['options'] if o['value'] == view['session']), None)
            curve_key = [view['session'], [[iso(p['event_time']), str(p['energy_kwh'])]
                                         for p in view['curve']]]
            key = [sid, marker_render_key(row, sid, curve_key, label)['popup']]
            if key == previous:
                raise PreventUpdate
            return [popup_live(row, view['curve'], label)], key
        except PreventUpdate:
            raise
        except Exception:
            app.logger.exception('Selected popup refresh failed')
            return no_update, None

    outputs = [Output('metric-active', 'children'), Output('metric-completed', 'children'), Output('metric-energy', 'children'),
               Output('transport-status', 'children'), Output('receipt-status', 'children'), Output('dashboard-error', 'children'),
               Output('station-layer', 'children', allow_duplicate=True),
               Output('station-details', 'children'), Output('session-select', 'options'), Output('session-select', 'value'),
               Output('retained-session', 'data'), Output('energy-curve', 'figure'), Output('session-state', 'children'),
               Output('station-history', 'children'), Output('event-count', 'children'), Output('render-cache', 'data')]

    @app.callback(outputs, Input('refresh-clock', 'n_intervals'), Input('selected-station', 'data'),
                  Input('session-select', 'value'), State('retained-session', 'data'), State('render-cache', 'data'),
                  State('visible-ids', 'data'), prevent_initial_call=True)
    def refresh(_tick, selected, requested, retained, render_cache=None, shown=None):
        ids = list(shown) if shown is not None else None
        try:
            # Avoid resending 431 popup trees and a chart when nothing changed.
            # Cache is browser-local; users never share selection state.
            metrics_now = store.metrics()
            status_now = status_provider() if status_provider else {}
            frame_key = [metrics_now['stored_events'], status_now.get('connection'),
                         status_now.get('deliveries'), status_now.get('error'), selected,
                         requested, (retained or {}).get('session_id'), status_now.get('last_received'),
                         status_now.get('event_time'), status_now.get('rejected'), ids]
            previous = render_cache if isinstance(render_cache, dict) else {}
            if frame_key == previous.get('frame', render_cache):
                raise PreventUpdate
            view = model.snapshot(selected, requested, retained)
            by_id = {r['station_id']: r for r in view['stations']}
            if ids is None:
                ids = [r['station_id'] for r in visible_rows(view['stations'], mode)]
            current = [by_id[sid] for sid in ids if sid in by_id]
            transport = view['transport']
            if transport.get('last_received'):
                receipt = 'Last received (UTC): ' + transport['last_received']
            elif transport.get('deliveries'):
                receipt = 'Receiving messages'
            else:
                receipt = 'No message received this run'
            if transport.get('deliveries') is not None:
                receipt += f" · {transport['deliveries']} deliveries / {transport.get('rejected', 0)} rejected"
            if transport.get('event_time'):
                receipt += ' · Simulation: ' + transport['event_time']
            selected_id = view['selected']['station_id'] if view['selected'] else None
            label = next((o['label'] for o in view['options'] if o['value'] == view['session']), None)
            curve_key = [view['session'], [[iso(p['event_time']), str(p['energy_kwh'])]
                                         for p in view['curve']]]
            marker_keys = {r['station_id']: marker_render_key(r, selected_id, curve_key, label)
                           for r in current}
            previous_markers = previous.get('markers', {})
            marker_patch = Patch()
            marker_changes = 0
            for index, row in enumerate(current):
                sid = row['station_id']
                old = previous_markers.get(sid, {})
                key = marker_keys[sid]
                if old.get('style') != key['style']:
                    color = COLORS[station_status(row)]
                    marker_patch[index]['props']['pathOptions'] = dict(color=color, fillColor=color)
                    marker_patch[index]['props']['fillColor'] = color
                    marker_patch[index]['props']['radius'] = 9 if sid == selected_id else 6
                    marker_changes += 1
            # A meter arriving at another station must not rebuild this user's
            # Plotly chart, dropdown or details. Cache belongs to this browser,
            # never a process-global selection shared by different viewers.
            history_key = [[str(r['day_utc']), r['completed_sessions'], str(r['total_energy_kwh'])]
                           for r in view['history']]
            panel_key = [marker_keys.get(selected_id), view['options'], view['retained'],
                         history_key, selected_id]
            panel_unchanged = previous.get('panel') == panel_key
            chart = (no_update if previous.get('curve') == curve_key
                     else energy_figure(view['curve'], view['session']))
            cache = dict(frame=frame_key, markers=marker_keys, panel=panel_key, curve=curve_key)
            active_ids = {r['session_id'] for r in view['active']}
            completed = bool(view['session']) and view['session'] not in active_ids
            session_state = 'Completed' if completed else 'Active' if view['session'] else 'Waiting'
            metrics = view['metrics']
            return (f"{metrics['active_sessions']:,}", f"{metrics['completed_sessions']:,}", f"{metrics['total_energy_kwh']:,.2f} kWh",
                    transport.get('connection', 'Status unavailable'), receipt, transport.get('error') or '',
                    marker_patch if marker_changes else no_update,
                    no_update if panel_unchanged else details(view['selected']),
                    no_update if panel_unchanged else view['options'],
                    no_update if panel_unchanged else view['session'],
                    no_update if panel_unchanged else view['retained'], chart,
                    session_state, no_update if panel_unchanged else history_panel(view['selected'], view['history']),
                    f"{metrics['stored_events']:,} unique stored events", cache)
        except PreventUpdate:
            raise
        except Exception as exc:
            # Keep the last known display; a failed query must not become healthy zeros.
            result = [no_update] * len(outputs)
            result[5] = f'Data refresh failed: {type(exc).__name__}. See the application log.'
            result[-1] = None
            app.logger.exception('Dashboard refresh failed')
            return tuple(result)

    app.dashboard_model = model
    return app


def run_dashboard(runtime, *, host='127.0.0.1', port=8050, refresh_ms=1000):
    """B's run_pipeline.py hook: show B's live runtime using its one shared store.

    B owns the store and runtime lifetime; this only blocks while the UI runs.
    Launch: python run_pipeline.py --db <new path> --dashboard ev_stream.dashboard.app:run_dashboard
    """
    app = create_app(runtime.store, mode='live', refresh_ms=refresh_ms,
                     status_provider=lambda: health_to_status(runtime.health()))
    app.run(host=host, port=port, debug=False, use_reloader=False)


"""Indexed recent history for broad, shallow pages on large PostgreSQL installations."""

# These are the two complete unfiltered predicates from Alerts.from_params().
# Use the original predicate and its bound customer list for both parent reads.
_UNSCOPED = '1=1'
_SCOPED = '1=1\nAND customer=ANY(%(customers)s)'

_PARENT = """
    SELECT id, history
      FROM alerts
     WHERE ({where}) AND fastpath_history_peak_100_v1(history) IS NOT NULL {floor}
     ORDER BY fastpath_history_peak_100_v1(history) DESC, id
     LIMIT {count} OFFSET {skip}
"""
_EXPAND = """
    SELECT p.id AS parent_id, h.*
      FROM {parents} p
      CROSS JOIN LATERAL unnest(p.history[1:100]) WITH ORDINALITY AS h
"""
_ORDER = 'update_time DESC NULLS FIRST, parent_id, ordinality'

# One event from each preceding parent outranks the best event of any
# parent beyond K, even when the timestamps tie. A Kth event from the seed
# can only raise this floor. Keep all tied parents up to the same K bound.
_TEMPLATE = """
    WITH seed AS MATERIALIZED ({seed}),
    seed_events AS MATERIALIZED ({seed_events}),
    cutoff AS (
        SELECT ARRAY[update_time] AS stamp FROM seed_events
         ORDER BY {order} OFFSET %(cutoff)s LIMIT 1
    ),
    tail AS MATERIALIZED ({tail}),
    winners AS MATERIALIZED (
        SELECT * FROM (SELECT * FROM seed_events UNION ALL {tail_events}) events
         ORDER BY {order} LIMIT %(size)s OFFSET %(offset)s
    )
    SELECT a.resource, a.environment, a.service, a."group", a.tags, a.attributes,
           a.origin, a.customer, w.id, w.event, w.severity, w.status, w.value,
           w.text, w.type, w.update_time, w."user", w.timeout
      FROM winners w JOIN alerts a ON a.id = w.parent_id
     WHERE {hydration}
     ORDER BY w.update_time DESC NULLS FIRST, w.parent_id, w.ordinality
"""


def configure_indexed_history(app, conn):
    app.extensions.pop('fastpath.indexed_history', None)
    if app.config.get('FASTPATH_INDEXED_HISTORY') is not True:
        return
    if app.config['HISTORY_LIMIT'] != 100:
        app.logger.warning('Indexed history requires HISTORY_LIMIT = 100; using flat history.')
        return
    with conn.cursor() as cur:
        cur.execute("""
            SELECT to_regprocedure('fastpath_history_peak_100_v1(history[])') IS NOT NULL
               AND EXISTS (
                    SELECT 1
                      FROM pg_catalog.pg_class r
                      JOIN pg_catalog.pg_index pk ON pk.indrelid = r.oid
                      JOIN pg_catalog.pg_attribute id ON id.attrelid = r.oid AND id.attname = 'id'
                     WHERE r.oid = 'alerts'::regclass AND r.relkind = 'r' AND NOT r.relhassubclass
                       AND pk.indisprimary AND pk.indisvalid AND pk.indimmediate
                       AND pk.indnkeyatts = 1 AND pk.indkey[0] = id.attnum
               ) AND count(*) = 2
              FROM pg_catalog.pg_index
             WHERE indrelid = 'alerts'::regclass AND indisvalid AND indisready
               AND indexrelid IN (to_regclass('fastpath_history_peak_100_v1_all'),
                                  to_regclass('fastpath_history_peak_100_v1_customer'))
        """)
        enabled, = cur.fetchone()
    if enabled:
        app.extensions['fastpath.indexed_history'] = True
    else:
        app.logger.warning('Indexed history requires the migrated ordinary alerts table and its ID primary key; using flat history.')


def indexed_page(query, page, page_size, history_limit):
    if history_limit != 100 or type(page) is not int or type(page_size) is not int:
        return None
    if page < 1 or page_size < 1 or page * page_size > 1000:
        return None
    if query.where == _UNSCOPED and not query.vars:
        where = _UNSCOPED
        hydration = 'TRUE'
    elif query.where == _SCOPED and query.vars.keys() == {'customers'} and len(query.vars['customers']) == 1:
        where = _SCOPED
        hydration = 'a.customer=ANY(%(customers)s)'
    else:
        return None

    needed = page * page_size
    seed_count = (needed + 7) // 8
    floor = """
        AND fastpath_history_peak_100_v1(history) >=
            COALESCE((SELECT stamp FROM cutoff), ARRAY['-infinity'::timestamp])
    """
    statement = _TEMPLATE.format(
        seed=_PARENT.format(where=where, floor='', count='%(seed)s', skip='0'),
        seed_events=_EXPAND.format(parents='seed'),
        tail=_PARENT.format(where=where, floor=floor, count='%(tail)s', skip='%(seed)s'),
        tail_events=_EXPAND.format(parents='tail'),
        order=_ORDER, hydration=hydration,
    )
    return statement, {**query.vars, 'size': page_size, 'offset': needed - page_size,
                       'cutoff': needed - 1, 'seed': seed_count, 'tail': needed - seed_count}

"""A scoped full-UUID alternate lookup for the optional sparse receipt indexes."""
import re

FULL_ID = re.compile(r'[a-fA-F0-9]{8}-[a-fA-F0-9]{4}-[a-fA-F0-9]{4}-[a-fA-F0-9]{4}-[a-fA-F0-9]{12}')
UNUSUAL = 'length(id)>36 OR id COLLATE pg_catalog."C"<>lower(id COLLATE pg_catalog."C")'
DIFFERENT = 'last_receive_id COLLATE pg_catalog."C" IS DISTINCT FROM id COLLATE pg_catalog."C"'
PREFIX = 'lower(left({field} COLLATE pg_catalog."C",36))'

# Only ordinary, non-inherited text tables with an immediate primary key qualify.
# A collation change or a failover is checked in the same statement as the candidates.
# Index readiness governs performance. The original predicate remains in each branch.
CAPABILITY = """
    SELECT t.relkind='r' AND NOT t.relhassubclass
       AND NOT t.relrowsecurity AND NOT t.relforcerowsecurity
       AND (pg_catalog.current_schemas(true))[1]='pg_catalog'
       AND (SELECT count(*)=2 FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_collation c ON c.oid=a.attcollation
            WHERE a.attrelid=t.oid AND a.attname IN ('id','last_receive_id') AND NOT a.attisdropped
              AND a.atttypid='pg_catalog.text'::regtype AND c.collnamespace='pg_catalog'::regnamespace
              AND (c.collname IN ('C','POSIX') OR (c.collprovider='d' AND d.datcollate IN ('C','POSIX')
                AND d.datctype IN ('C','POSIX') AND coalesce(to_jsonb(d)->>'datlocprovider','c')='c')))
       AND EXISTS (SELECT FROM pg_catalog.pg_index i JOIN pg_catalog.pg_attribute a
                        ON a.attrelid=i.indrelid AND a.attnum=i.indkey[0]
             WHERE i.indrelid=t.oid AND i.indisprimary AND i.indisvalid AND i.indimmediate
               AND i.indnkeyatts=1 AND a.attname='id')
       AND (SELECT count(*)=2 FROM pg_catalog.pg_index i JOIN pg_catalog.pg_class x ON x.oid=i.indexrelid
                        JOIN pg_catalog.pg_am m ON m.oid=x.relam
             WHERE i.indrelid=t.oid AND i.indisready AND i.indisvalid AND i.indislive AND i.indnkeyatts=1 AND i.indnatts=1
               AND i.indpred IS NOT NULL AND i.indexprs IS NOT NULL AND m.amname='btree'
               AND i.indcollation[0]='pg_catalog."C"'::regcollation AND i.indoption[0]=0
               AND EXISTS (SELECT FROM pg_catalog.pg_opclass op WHERE op.oid=i.indclass[0]
                            AND op.opcdefault AND op.opcname='text_ops' AND op.opcnamespace='pg_catalog'::regnamespace)
               AND (x.relname,pg_catalog.pg_get_indexdef(i.indexrelid,1,false),
                    pg_catalog.pg_get_expr(i.indpred,t.oid,false)) IN (
                      ('fastpath_detail_unusual_id','lower("left"((id COLLATE "C"), 36))',
                       '((length(id) > 36) OR ((id COLLATE "C") <> lower((id COLLATE "C"))))'),
                      ('fastpath_detail_changed_receipt','lower("left"((last_receive_id COLLATE "C"), 36))',
                       '((last_receive_id COLLATE "C") IS DISTINCT FROM (id COLLATE "C"))'))) AS ok
      FROM pg_catalog.pg_class t JOIN pg_catalog.pg_database d ON d.datname=current_database()
     WHERE t.oid='alerts'::regclass
"""


def find_receipt(db, identifier, customers, scope):
    # A primary-key match, an irregular stored ID and a changed receipt may
    # all designate one alert. Deduplicate across arms *before* detecting ambiguity.
    arms = [f'SELECT id FROM alerts WHERE id=%(normalized)s AND {scope}']
    for field, condition in [('id', UNUSUAL), ('last_receive_id', DIFFERENT)]:
        prefix = PREFIX.format(field=field)
        arms.append(f'SELECT id FROM alerts WHERE ({condition}) AND {prefix}=%(normalized)s COLLATE pg_catalog."C" '
                    f'AND {field} ~* %(pattern)s AND {scope}')
    # Two distinct primary keys from any one arm already establish ambiguity.
    # Limit each index probe before merging; a popular sender alias may have many parents.
    bounded = ' UNION '.join(f'({arm} LIMIT 2)' for arm in arms)
    query = f"""
        WITH detail_capability AS ({CAPABILITY}), hits AS (
            SELECT id FROM ({bounded}) AS eligible
             WHERE (SELECT ok FROM detail_capability) LIMIT 2
        ), resolution AS (
            SELECT min(id) AS id, count(*) AS matches FROM hits
        )
        SELECT a.* FROM resolution r JOIN alerts a ON a.id=r.id
         WHERE r.matches=1 AND {scope}
        UNION ALL
        SELECT (NULL::alerts).* FROM resolution
         WHERE matches>1 OR NOT (SELECT ok FROM detail_capability)
    """
    rows = db._fetchall(query, {'normalized': identifier.lower(), 'pattern': '^' + identifier,
                                'customers': customers})
    if not rows:
        return None
    if len(rows) == 1 and getattr(rows[0], 'id', None) is not None:
        return rows[0]
    # A NULL row signals ambiguity or an ineligible schema. Only the ordinary
    # scoped lookup loads the actual alert body when several parents match.
    return NotImplemented

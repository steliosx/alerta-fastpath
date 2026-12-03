"""Read simple PostgreSQL history fields using bounded string searches."""

from psycopg2.extras import CompositeCaster


class HistoryCaster(CompositeCaster):
    @classmethod
    def tokenize(cls, record):
        # The array decoder, arity check, column casts and returned record class
        # all belong to psycopg. Only the intermediate list of text fields changes.
        if len(record) < 256 or not record.startswith('(') or not record.endswith(')'):
            return super().tokenize(record)
        stop = len(record) - 1
        start = 1
        fields = []
        while True:
            if start < stop and record[start] == '"':
                end = record.find('"', start + 1, stop)
                while end >= 0 and end + 1 < stop and record[end + 1] == '"':
                    end = record.find('"', end + 2, stop)
                if end < 0:
                    return super().tokenize(record)
                delimiter = end + 1
                if delimiter != stop and record[delimiter] != ',':
                    return super().tokenize(record)
                value = record[start + 1:end].replace('""', '"').replace('\\\\', '\\')
            else:
                delimiter = record.find(',', start, stop)
                if delimiter < 0:
                    delimiter = stop
                value = record[start:delimiter]
                if '"' in value or '(' in value or ')' in value:
                    return super().tokenize(record)
                if not value:
                    value = None
            fields.append(value)
            if delimiter == stop:
                return fields
            start = delimiter + 1

"""Tokenize simple PostgreSQL history records without scanning each character in Python's regex engine."""

from psycopg2.extras import CompositeCaster


class HistoryCaster(CompositeCaster):
    def tokenize(self, record):
        # Quoted delimiters, backslashes and embedded quotes use psycopg's parser.
        # Keep psycopg's array decoder, arity checks, per-OID casts and result type.
        if not record.startswith('(') or not record.endswith(')') or '\\' in record:
            return super().tokenize(record)
        fields = record[1:-1].split(',', len(self.atttypes))
        if len(fields) != len(self.atttypes):
            return super().tokenize(record)
        for i, value in enumerate(fields):
            if '"' in value:
                if not (value.startswith('"') and value.endswith('"') and value.count('"') == 2):
                    return super().tokenize(record)
                fields[i] = value[1:-1]
            elif '(' in value or ')' in value:
                return super().tokenize(record)
            elif not value:
                fields[i] = None
        return fields

"""Lossless native JSON and the Deribit instrument request for the minute ticker sampler."""
from decimal import Decimal, InvalidOperation
import json

from .contracts import integer

METHOD = 'public/get_instruments'
PARAMS = dict(currency='any', kind='any', expired='false', extended='true')


def _pairs(items):
    result = {}
    for name, value in items:
        if name in result:
            raise ValueError('duplicate native JSON key')
        result[name] = value
    return result


def decimal_value(value):
    # Adapters parse native JSON decimals losslessly; accepting a float here would
    # silently inherit an already rounded exchange price or quantity.
    if not isinstance(value, str) or not value or len(value) > 128:
        raise ValueError("bounded decimal string required")
    try:
        result = Decimal(value)
    except InvalidOperation as exc:
        raise ValueError("invalid decimal") from exc
    if not result.is_finite() or abs(result.as_tuple().exponent) > 100 or abs(result.adjusted()) > 100:
        raise ValueError("decimal outside configured numeric domain")
    return result


def _int(value):
    if len(value) > 128:
        raise ValueError('native integer exceeds numeric bound')
    return int(value)


def native_json(body, *, max_bytes=2*1024*1024):
    integer(max_bytes, 'max_bytes', 1)
    if type(body) is not bytes or len(body) > max_bytes:
        raise ValueError('native message byte bound')
    def reject(value):
        raise ValueError('nonfinite native JSON number')
    try:
        value = json.loads(body, parse_float=decimal_value, parse_int=_int,
                           parse_constant=reject, object_pairs_hook=_pairs)
    except (RecursionError, UnicodeError) as exc:
        raise ValueError('invalid native JSON nesting/encoding') from exc
    if not isinstance(value, dict):
        raise ValueError('native message must be an object')
    return value

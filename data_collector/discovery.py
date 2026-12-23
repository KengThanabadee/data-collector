"""Projection of a retired Deribit discovery reply, read by deribit_metadata."""
from dataclasses import asdict
from decimal import Decimal

from .contracts import InstrumentKey,RawRecord,canonical,digest,integer,strict_json
from .decoders import native_json

METHOD='public/get_instruments'
PARAMS=dict(currency='any',kind='any',expired='false',extended='true')


def _native_values(value):
    if isinstance(value,Decimal):return str(value)
    if isinstance(value,dict):return {k:_native_values(v) for k,v in value.items()}
    if isinstance(value,list):return [_native_values(v) for v in value]
    return value


def project_instruments(record,*,max_instruments=10000):
    """Complete classification; no prefix selection and no inferred combo legs."""
    integer(max_instruments,'instrument count',1)
    if max_instruments>100000:raise ValueError('bounded discovery projection required')
    if (not isinstance(record,RawRecord) or record.venue!='deribit' or record.kind!='rest_response' or
            record.native_product!='discovery' or record.channel!=METHOD or record.instrument is not None):
        raise ValueError('Deribit discovery raw response required')
    fields=strict_json(record.native_fields_json)
    if (fields.get('schema')!='dc.deribit-discovery/1' or fields.get('params')!=PARAMS or
            fields.get('status')!=200 or fields.get('complete') is not True or fields.get('error') is not None):
        raise ValueError('complete successful discovery response required')
    value=native_json(record.body,max_bytes=16*1024*1024)
    if 'error' in value or value.get('jsonrpc')!='2.0' or not isinstance(value.get('result'),list):
        raise ValueError('successful native discovery result required')
    rows=value['result']
    if len(rows)>max_instruments:raise ValueError('instrument count bound; no subset selected')
    raw_sha256=digest(record.to_bytes())
    selected=[];excluded=[];blocked=[];symbols=set()
    families={kind:dict(observed=0,selected=0,excluded=0,blocked=0)
        for kind in ('spot','future','option','future_combo','option_combo')}
    for index,row in enumerate(rows):
        if not isinstance(row,dict):raise ValueError('discovery row must be an object')
        name=row.get('instrument_name');kind=row.get('kind');base=row.get('base_currency')
        if not isinstance(name,str) or not name or not isinstance(kind,str) or not isinstance(base,str):
            raise ValueError('unrecognized discovery identity; previous universe retained')
        if name in symbols:raise ValueError('duplicate discovery symbol')
        symbols.add(name);reference=dict(row_index=index,native_symbol=name,native_product=kind)
        family=families.setdefault(kind,dict(observed=0,selected=0,excluded=0,blocked=0));family['observed']+=1
        if kind in {'future_combo','option_combo'}:
            family['blocked']+=1;blocked.append(dict(**reference,reason='combo_leg_scope_unverified'));continue
        if kind not in {'spot','future','option'}:
            family['blocked']+=1;blocked.append(dict(**reference,reason='native_kind_unverified'));continue
        if base not in {'BTC','ETH'}:
            family['excluded']+=1;excluded.append(dict(**reference,reason='outside_BTC_ETH_underlying_scope'));continue
        created=row.get('creation_timestamp');identity=row.get('instrument_id')
        integer(created,'native creation ms',1);integer(identity,'native instrument id',1)
        if created>2**63//1_000_000 or identity>2**63-1:raise ValueError('native identity integer bound')
        key=InstrumentKey('deribit',record.environment,kind,name,f'id:{identity}:creation:{created}')
        family['selected']+=1
        selected.append(dict(instrument=asdict(key),effective_at_ns=None,attributes=dict(
            native=_native_values(row),native_decimal_encoding='decimal-as-string/1',
            source_record_id=record.record_id,source_raw_sha256=raw_sha256,row_index=index)))
    return canonical(dict(schema='dc.deribit-universe/1',response_record_id=record.record_id,
        response_raw_sha256=raw_sha256,request_record_id=fields['request_record_id'],
        params=PARAMS,observed_at_utc_ns=record.receipt.receive_utc_ns,total_rows=len(rows),
        selected=selected,excluded=excluded,blocked=blocked,families=families))

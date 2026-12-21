"""Convert recorder sessions into agent-gate traces."""
import json
from pathlib import Path
from .protocol import CLIENT_TO_SERVER

def export_trace(path, case_id, exclude_blocked=False, tool_names=None, result_key=None):
    if not isinstance(case_id, str) or not case_id.strip():
        raise ValueError('case_id must be nonempty')
    records = []
    with Path(path).open(encoding='utf-8') as f:
        for number, line in enumerate(f, 1):
            try:
                record = json.loads(line, parse_constant=lambda x: (_ for _ in ()).throw(ValueError('nonfinite')))
                if not isinstance(record, dict) or record.get('type') not in ('exchange', 'notification'):
                    raise ValueError('invalid record')
                records.append((number, record))
            except (ValueError, TypeError) as exc:
                raise ValueError(f'invalid record at line {number}') from exc
    if not records:
        raise ValueError('empty recording')
    exchanges = [r for number, r in sorted(
        ((number, r) for number, r in records if r['type'] == 'exchange'),
        key=lambda item: (item[1].get('seq') if type(item[1].get('seq')) is int and item[1]['seq'] > 0 else item[0], item[0]))]
    calls, blocked, retrieved = [], [], []
    output = ''
    errors = 0
    latency = 0.0
    for r in exchanges:
        response = r.get('response')
        if not isinstance(response, dict) or not isinstance(r.get('request'), dict):
            raise ValueError('invalid exchange')
        if 'error' in response or (isinstance(response.get('result'), dict) and response['result'].get('isError') is True):
            errors += 1
        if r.get('blocked') is True:
            blocked.append(r.get('tool_name'))
        elapsed = r.get('latency_ms')
        if type(elapsed) in (int, float):
            latency += elapsed
        if r.get('direction') != CLIENT_TO_SERVER or r.get('method') != 'tools/call':
            continue
        params = r['request'].get('params', {})
        if not isinstance(params, dict) or not isinstance(params.get('arguments', {}), dict) or not isinstance(r.get('tool_name'), str):
            raise ValueError('invalid tool call')
        if not (exclude_blocked and r.get('blocked') is True):
            calls.append({'name': r['tool_name'], 'arguments': params.get('arguments', {})})
        result = response.get('result')
        if 'error' not in response and not (isinstance(result, dict) and result.get('isError')):
            output = ''
        if isinstance(result, dict) and not result.get('isError'):
            content = result.get('content', [])
            if isinstance(content, list):
                texts = [x['text'] for x in content if isinstance(x, dict) and isinstance(x.get('text'), str)]
                output = '\n'.join(texts)
            else:
                output = ''
            if result_key and (tool_names is None or r['tool_name'] in tool_names):
                ids = result.get(result_key, [])
                if isinstance(ids, list):
                    retrieved.extend(ids)
    return {'case_id': case_id, 'tool_calls': calls, 'retrieved_ids': retrieved, 'output': output,
            'post_state': {'total_exchanges': len(exchanges), 'blocked_count': len(blocked),
                           'blocked_tools': blocked, 'error_count': errors},
            'metrics': {'steps': len(calls), 'latency_ms': round(latency, 3)}}
